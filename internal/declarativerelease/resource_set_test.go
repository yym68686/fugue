package declarativerelease

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestResourceSetRequiresOrderedUniqueIdentitiesAndPrimary(t *testing.T) {
	valid := `{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2,"strategy":{"type":"RollingUpdate"}}},{"apiVersion":"v1","kind":"Service","metadata":{"name":"fugue-api-tls","namespace":"fugue-system"}}],"kind":"ComponentResourceSet"}`
	set, err := DecodeResourceSet(bytes.NewBufferString(valid))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := set.Primary(Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api", Replicas: 2, RolloutMode: "rolling"}); err != nil {
		t.Fatal(err)
	}
	reversed := `{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"v1","kind":"Service","metadata":{"name":"fugue-api-tls","namespace":"fugue-system"}},{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2,"strategy":{"type":"RollingUpdate"}}}],"kind":"ComponentResourceSet"}`
	if _, err := DecodeResourceSet(bytes.NewBufferString(reversed)); err == nil {
		t.Fatal("out-of-order resource set was accepted")
	}
}

func TestPredecessorPrimaryValidatesHistoricalStrategyIndependently(t *testing.T) {
	const manifest = `{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"dns-standby","namespace":"test"},"spec":{"updateStrategy":{"type":"OnDelete"}}}],"kind":"ComponentResourceSet"}`
	set, err := DecodeResourceSet(strings.NewReader(manifest))
	if err != nil {
		t.Fatal(err)
	}
	workload := Workload{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "test", Name: "dns-standby", RolloutMode: "rolling"}
	if _, err := set.Primary(workload); err == nil {
		t.Fatal("forward validation accepted the wrong rollout strategy")
	}
	if _, err := set.PredecessorPrimary(workload); err != nil {
		t.Fatalf("historical strategy rejected: %v", err)
	}
	set.Items[0]["spec"].(map[string]any)["updateStrategy"].(map[string]any)["type"] = "Unknown"
	if _, err := set.PredecessorPrimary(workload); err == nil {
		t.Fatal("unsupported historical strategy accepted")
	}
}

func TestResourceDesiredSubsetAllowsServerDefaultsButRejectsDesiredDrift(t *testing.T) {
	desired := map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": "fugue-api-tls", "namespace": "fugue-system"},
		"spec":     map[string]any{"ports": []any{map[string]any{"port": 8443.0}}, "publishNotReadyAddresses": false},
	}
	live := deepCopyMap(desired)
	liveMetadata := live["metadata"].(map[string]any)
	liveMetadata["uid"] = "generated"
	liveSpec := live["spec"].(map[string]any)
	liveSpec["clusterIP"] = "10.43.0.1"
	delete(liveSpec, "publishNotReadyAddresses")
	if !ResourceDesiredSubset(desired, live) {
		t.Fatal("server-populated fields made desired subset fail")
	}
	live["spec"].(map[string]any)["ports"].([]any)[0].(map[string]any)["port"] = 9443.0
	if ResourceDesiredSubset(desired, live) {
		t.Fatal("desired port drift was accepted")
	}
}

func TestResourceDesiredSubsetComparesKubernetesMapListsBySchemaKey(t *testing.T) {
	desired := map[string]any{
		"spec": map[string]any{"template": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{
				"name": "guardian",
				"volumeMounts": []any{
					map[string]any{"name": "tmp", "mountPath": "/tmp"},
					map[string]any{"name": "recovery", "mountPath": "/var/run/recovery", "readOnly": true},
				},
			}},
			"volumes": []any{
				map[string]any{"name": "tmp", "emptyDir": map[string]any{}},
				map[string]any{"name": "recovery", "secret": map[string]any{"secretName": "recovery-key"}},
			},
		}}},
	}
	live := deepCopyMap(desired)
	podSpec := live["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	podSpec["volumes"] = []any{
		map[string]any{"name": "recovery", "secret": map[string]any{"secretName": "recovery-key", "defaultMode": json.Number("420")}},
		map[string]any{"name": "tmp", "emptyDir": map[string]any{}},
	}
	container := podSpec["containers"].([]any)[0].(map[string]any)
	container["volumeMounts"] = []any{
		map[string]any{"name": "recovery", "mountPath": "/var/run/recovery", "readOnly": true},
		map[string]any{"name": "tmp", "mountPath": "/tmp"},
	}
	if !ResourceDesiredSubset(desired, live) {
		t.Fatal("Kubernetes map-list reordering was treated as resource drift")
	}

	drifted := deepCopyMap(live)
	driftedSpec := drifted["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	driftedSpec["volumes"].([]any)[0].(map[string]any)["secret"].(map[string]any)["secretName"] = "other-key"
	if ResourceDesiredSubset(desired, drifted) {
		t.Fatal("Kubernetes map-list value drift was accepted")
	}

	positionalDesired := map[string]any{"items": []any{map[string]any{"name": "first"}, map[string]any{"name": "second"}}}
	positionalLive := map[string]any{"items": []any{map[string]any{"name": "second"}, map[string]any{"name": "first"}}}
	if ResourceDesiredSubset(positionalDesired, positionalLive) {
		t.Fatal("an undeclared positional list was treated as a Kubernetes map list")
	}
}

func TestResourceDesiredSubsetComparesServicePortsByName(t *testing.T) {
	desired := map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"spec": map[string]any{"ports": []any{
			map[string]any{"name": "dns-udp", "port": json.Number("5353"), "protocol": "UDP", "targetPort": json.Number("5353")},
			map[string]any{"name": "dns-tcp", "port": json.Number("5353"), "protocol": "TCP", "targetPort": json.Number("5353")},
		}},
	}
	live := deepCopyMap(desired)
	ports := live["spec"].(map[string]any)["ports"].([]any)
	ports[0], ports[1] = ports[1], ports[0]
	if !ResourceDesiredSubset(desired, live) {
		t.Fatal("Service port reordering was treated as resource drift")
	}
	live["spec"].(map[string]any)["ports"].([]any)[0].(map[string]any)["protocol"] = "SCTP"
	if ResourceDesiredSubset(desired, live) {
		t.Fatal("Service port protocol drift was accepted")
	}
}

func TestServiceDefaultConvergenceUsesKubernetesEncodingAndExactSchema(t *testing.T) {
	var service corev1.Service
	const declaration = `{"apiVersion":"v1","kind":"Service","spec":{"publishNotReadyAddresses":false,"ports":[{"name":"dns-udp","protocol":"UDP","port":5353,"targetPort":5353},{"name":"dns-tcp","protocol":"TCP","port":5353,"targetPort":5353}],"selector":{"app":"resolver"},"type":"ClusterIP"}}`
	if err := json.Unmarshal([]byte(declaration), &service); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(service)
	if err != nil {
		t.Fatal(err)
	}
	decode := func(raw []byte) map[string]any {
		t.Helper()
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		var object map[string]any
		if err := decoder.Decode(&object); err != nil {
			t.Fatal(err)
		}
		return object
	}
	desired, live := decode([]byte(declaration)), decode(encoded)
	if _, present := live["spec"].(map[string]any)["publishNotReadyAddresses"]; present {
		t.Fatal("Kubernetes encoding no longer omits false; revisit compatibility")
	}
	if mismatch := ResourceDesiredMismatch(desired, live); mismatch != "" || !ResourceDesiredSubset(desired, live) {
		t.Fatalf("API default is treated as drift: %s", mismatch)
	}
	for _, scenario := range []string{"true", "null", "true omitted", "string false", "different kind", "different version", "no schema", "nested spec", "other false field"} {
		t.Run(scenario, func(t *testing.T) {
			want, got := deepCopyMap(desired), deepCopyMap(live)
			d, l := want["spec"].(map[string]any), got["spec"].(map[string]any)
			switch scenario {
			case "true":
				l["publishNotReadyAddresses"] = true
			case "null":
				l["publishNotReadyAddresses"] = nil
			case "true omitted":
				d["publishNotReadyAddresses"] = true
			case "string false":
				d["publishNotReadyAddresses"] = "false"
			case "different kind":
				want["kind"], got["kind"] = "OtherResource", "OtherResource"
			case "different version":
				want["apiVersion"], got["apiVersion"] = "example.test/v1", "example.test/v1"
			case "no schema":
				delete(want, "kind")
				delete(want, "apiVersion")
			case "nested spec":
				d["template"] = map[string]any{"spec": map[string]any{"publishNotReadyAddresses": false}}
				l["template"] = map[string]any{"spec": map[string]any{}}
			case "other false field":
				d["unknownDefault"] = false
			}
			if ResourceDesiredMismatch(want, got) == "" || ResourceDesiredSubset(want, got) {
				t.Fatal("schema or desired-field drift was accepted")
			}
		})
	}
	// A normalized default must not mask another field's genuine drift.
	live["spec"].(map[string]any)["selector"].(map[string]any)["app"] = "foreign"
	if mismatch := ResourceDesiredMismatch(desired, live); mismatch != "spec.selector.app" {
		t.Fatalf("wrong drift diagnostic after default normalization: %s", mismatch)
	}
}

func TestVolumeMountDefaultConvergenceUsesKubernetesEncodingAndExactSchema(t *testing.T) {
	const declaration = `{"apiVersion":"apps/v1","kind":"Deployment","spec":{"template":{"spec":{"containers":[{"name":"renew","volumeMounts":[{"name":"bundle","mountPath":"/bundle","readOnly":false},{"name":"trust","mountPath":"/trust","readOnly":true}]}]}}}}`
	var deployment appsv1.Deployment
	if err := json.Unmarshal([]byte(declaration), &deployment); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(deployment)
	if err != nil {
		t.Fatal(err)
	}
	want, got := decodeTestObject(t, []byte(declaration)), decodeTestObject(t, encoded)
	mounts := func(obj map[string]any) []any {
		return obj["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["volumeMounts"].([]any)
	}
	if _, present := mounts(got)[0].(map[string]any)["readOnly"]; present {
		t.Fatal("Kubernetes encoding no longer omits false; revisit compatibility")
	}
	mounts(got)[0], mounts(got)[1] = mounts(got)[1], mounts(got)[0]
	if mismatch := ResourceDesiredMismatch(want, got); mismatch != "" {
		t.Fatalf("writable mount default is treated as drift: %s", mismatch)
	}
	for name, modify := range map[string]func(map[string]any, map[string]any){
		"read-only mount lost": func(_, live map[string]any) { delete(mounts(live)[0].(map[string]any), "readOnly") },
		"not writable":         func(_, live map[string]any) { mounts(live)[1].(map[string]any)["readOnly"] = true },
		"not a boolean":        func(_, live map[string]any) { mounts(live)[1].(map[string]any)["readOnly"] = "false" },
		"null":                 func(_, live map[string]any) { mounts(live)[1].(map[string]any)["readOnly"] = nil },
		"wrong kind":           func(desired, live map[string]any) { desired["kind"], live["kind"] = "Unknown", "Unknown" },
		"nested field": func(desired, live map[string]any) {
			mounts(desired)[0].(map[string]any)["arbitrary"] = map[string]any{"readOnly": false}
			mounts(live)[1].(map[string]any)["arbitrary"] = map[string]any{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			desired, live := deepCopyMap(want), deepCopyMap(got)
			modify(desired, live)
			if mismatch := ResourceDesiredMismatch(desired, live); !strings.HasSuffix(mismatch, ".readOnly") {
				t.Fatalf("mount drift not detected at readOnly: %q", mismatch)
			}
		})
	}
}

func decodeTestObject(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var object map[string]any
	if err := decoder.Decode(&object); err != nil {
		t.Fatal(err)
	}
	return object
}

func TestResourceDesiredMismatchSharesComparisonWithoutLeakingValues(t *testing.T) {
	desired := map[string]any{"spec": map[string]any{"ports": []any{
		map[string]any{"name": "dns-udp", "protocol": "UDP"},
		map[string]any{"name": "dns-tcp", "protocol": "TCP"},
	}}}
	live := map[string]any{"spec": map[string]any{"ports": []any{
		map[string]any{"name": "dns-tcp", "protocol": "SCTP"},
		map[string]any{"name": "dns-udp", "protocol": "UDP"},
	}}}
	if got := ResourceDesiredMismatch(desired, live); got != "spec.ports[1].protocol" {
		t.Fatalf("keyed port diagnostic = %q", got)
	}
	live["spec"].(map[string]any)["ports"].([]any)[0].(map[string]any)["name"] = "dns-udp"
	if got := ResourceDesiredMismatch(desired, live); got != "spec.ports.duplicateKey" || ResourceDesiredSubset(desired, live) {
		t.Fatalf("duplicated map-list diagnostic = %q", got)
	}
	for _, objects := range [][2]map[string]any{
		{{"data": map[string]any{"password": "private expected"}}, {"data": map[string]any{"password": "private observed"}}},
		{{"spec": map[string]any{"containers": []any{map[string]any{"env": []any{map[string]any{"value": "private expected"}}}}}}, {"spec": map[string]any{"containers": []any{map[string]any{"env": []any{map[string]any{"value": "private observed"}}}}}}},
	} {
		got := ResourceDesiredMismatch(objects[0], objects[1])
		if got == "" || strings.Contains(got, "private") || ResourceDesiredSubset(objects[0], objects[1]) {
			t.Fatalf("diagnostic disclosed values or accepted drift: %q", got)
		}
	}
}

func TestBindManifestCASBindsPresentResourcesAndAllowsDeclaredCreate(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"template":{"metadata":{},"spec":{"containers":[]}}}},{"apiVersion":"v1","kind":"Service","metadata":{"name":"fugue-api-tls","namespace":"fugue-system"}}],"kind":"ComponentResourceSet"}`)
	observation := stableObservation("api-uid", "50", "ghcr.io/example/fugue-api@"+testDigest, testSHA1)
	observation.Resources = append(observation.Resources, ResourceObservation{
		Identity: ResourceIdentity{APIVersion: "v1", Kind: "Service", Namespace: "fugue-system", Name: "fugue-api-tls"},
	})
	bound, err := BindManifestCAS(manifest, observation)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(bound, []byte(`"uid":"api-uid"`)) != 1 || bytes.Contains(bound, []byte(`"uid":""`)) {
		t.Fatalf("resource-set CAS did not preserve create semantics: %s", bound)
	}
}

func TestRetainOnRollbackIsRestrictedToPVC(t *testing.T) {
	unsafe := `{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"v1","kind":"Service","metadata":{"annotations":{"fugue.pro/release-retain-on-rollback":"true"},"name":"fugue-api-tls","namespace":"fugue-system"}}],"kind":"ComponentResourceSet"}`
	if _, err := DecodeResourceSet(bytes.NewBufferString(unsafe)); err == nil {
		t.Fatal("non-PVC retained resource was accepted")
	}
}

func TestPredecessorConvergenceManifestOnlyDropsReleaseOwnershipMetadata(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"annotations":{"fugue.pro/artifact-receipt-digest":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fugue.pro/production-config-sha":"1111111111111111111111111111111111111111","fugue.pro/release-plan-digest":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","stable.example/key":"keep"},"labels":{"app.kubernetes.io/managed-by":"new-owner","stable.example/key":"keep"},"name":"fugue-fugue-api","namespace":"fugue-system"},"spec":{"replicas":2,"template":{"metadata":{"annotations":{"fugue.pro/oci-revision":"1111111111111111111111111111111111111111","fugue.pro/production-config-sha":"1111111111111111111111111111111111111111","fugue.pro/source-commit":"1111111111111111111111111111111111111111"}},"spec":{"containers":[{"image":"ghcr.io/example/fugue-api@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","name":"api"}]}}}}],"kind":"ComponentResourceSet"}`)
	witness, err := PredecessorConvergenceManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	for _, removed := range [][]byte{
		[]byte(`app.kubernetes.io/managed-by`),
		[]byte(`fugue.pro/artifact-receipt-digest`),
		[]byte(`fugue.pro/oci-revision`),
		[]byte(`fugue.pro/production-config-sha`),
		[]byte(`fugue.pro/release-plan-digest`),
	} {
		if bytes.Contains(witness, removed) {
			t.Fatalf("release-only metadata %q remains in predecessor witness: %s", removed, witness)
		}
	}
	for _, retained := range [][]byte{
		[]byte(`stable.example/key`),
		[]byte(`fugue.pro/source-commit`),
		[]byte(`"replicas":2`),
		[]byte(`ghcr.io/example/fugue-api@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc`),
	} {
		if !bytes.Contains(witness, retained) {
			t.Fatalf("operational predecessor field %q was dropped: %s", retained, witness)
		}
	}
}

func TestRuntimeResourcesRollbackWitnessDropsOnlyBoundContainerResources(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"name":"edge-control-de","namespace":"fugue-system"},"spec":{"template":{"metadata":{"annotations":{"stable":"keep"}},"spec":{"containers":[{"command":["keep"],"image":"ghcr.io/example/edge@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","name":"edge-control","resources":{"limits":{"memory":"1Gi"}}},{"image":"ghcr.io/example/sidecar@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","name":"sidecar","resources":{"limits":{"memory":"64Mi"}}}]}}}}],"kind":"ComponentResourceSet"}`)
	target := RuntimeResourceTarget{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control-de", Container: "edge-control", ContainerType: "container"}
	witness, err := RuntimeResourcesRollbackWitness(manifest, []RuntimeResourceTarget{target})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(witness, []byte(`"memory":"1Gi"`)) || !bytes.Contains(witness, []byte(`"memory":"64Mi"`)) || !bytes.Contains(witness, []byte(`"command":["keep"]`)) {
		t.Fatalf("runtime rollback witness changed more than the bound resources object: %s", witness)
	}
	if _, err := RuntimeResourcesRollbackWitness(manifest, []RuntimeResourceTarget{{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "edge-control-de", Container: "missing", ContainerType: "container"}}); err == nil {
		t.Fatal("missing runtime resource container was accepted")
	}
}

func TestBootstrapPredecessorAllowsOnlyAbsentForwardInitContainer(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"edge-worker-a","namespace":"fugue-system"},"spec":{"template":{"metadata":{"annotations":{"fugue.pro/source-commit":"1111111111111111111111111111111111111111","stable.example/key":"keep"}},"spec":{"containers":[{"image":"ghcr.io/example/fugue-edge@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","name":"edge"},{"image":"docker.io/library/caddy@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","name":"caddy"}]}}}}],"kind":"ComponentResourceSet"}`)
	release := PlanRelease{ArtifactTargets: []ArtifactTarget{
		{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-worker-a", Container: "edge", ContainerType: "container"},
		{APIVersion: "apps/v1", Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-worker-a", Container: "edge-workload-identity", ContainerType: "init-container"},
	}}
	witness, err := BootstrapPredecessorConvergenceManifest(manifest, release)
	if err != nil {
		t.Fatalf("forward-only init container made bootstrap LKG invalid: %v", err)
	}
	if bytes.Contains(witness, []byte("ghcr.io/example/fugue-edge")) {
		t.Fatal("bootstrap convergence witness retained primary image identity")
	}
	if bytes.Contains(witness, []byte("docker.io/library/caddy")) {
		t.Fatal("bootstrap convergence witness retained sidecar image identity")
	}
	if bytes.Contains(witness, []byte("fugue.pro/source-commit")) || !bytes.Contains(witness, []byte("stable.example/key")) {
		t.Fatalf("bootstrap convergence witness did not isolate renderer source identity: %s", witness)
	}
	invalid := bytes.Replace(manifest, []byte(`"containers":[`), []byte(`"containers":"invalid","ignored":[`), 1)
	if _, err := BootstrapPredecessorConvergenceManifest(invalid, release); err == nil {
		t.Fatal("invalid primary container list was accepted")
	}
}

func TestRetryPredecessorConvergenceManifestDropsOnlyRenderedTargetIdentity(t *testing.T) {
	release := PlanRelease{
		Workload: Workload{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fugue-system", Name: "telemetry", Container: "telemetry-agent", FieldManager: "fugue-telemetry-declarative"},
	}
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"annotations":{"fugue.pro/artifact-receipt-digest":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fugue.pro/production-config-sha":"1111111111111111111111111111111111111111","fugue.pro/release-plan-digest":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","stable.example/key":"keep"},"labels":{"app.kubernetes.io/managed-by":"fugue-telemetry-declarative"},"name":"telemetry","namespace":"fugue-system"},"spec":{"replicas":1,"strategy":{"type":"RollingUpdate"},"template":{"metadata":{"annotations":{"fugue.pro/artifact-image":"ghcr.io/example/telemetry@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","fugue.pro/artifact-receipt-digest":"sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd","fugue.pro/oci-revision":"1111111111111111111111111111111111111111","fugue.pro/production-config-sha":"1111111111111111111111111111111111111111","fugue.pro/release-plan-digest":"sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee","fugue.pro/source-commit":"1111111111111111111111111111111111111111","stable.example/template-key":"keep"}},"spec":{"containers":[{"env":[{"name":"LIMIT","value":"16"}],"image":"ghcr.io/example/telemetry@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","name":"telemetry-agent"}]}}}}],"kind":"ComponentResourceSet"}`)
	witnessRaw, err := RetryPredecessorConvergenceManifest(manifest, release)
	if err != nil {
		t.Fatal(err)
	}
	for _, removed := range []string{"fugue.pro/artifact-image", "fugue.pro/artifact-receipt-digest", "fugue.pro/production-config-sha", "fugue.pro/release-plan-digest", "fugue.pro/oci-revision", "fugue.pro/source-commit", "ghcr.io/example/telemetry@"} {
		if bytes.Contains(witnessRaw, []byte(removed)) {
			t.Fatalf("rendered identity %q remains in retry witness: %s", removed, witnessRaw)
		}
	}
	for _, retained := range []string{"app.kubernetes.io/managed-by", "fugue-telemetry-declarative", "stable.example/key", "stable.example/template-key", `"name":"LIMIT"`, `"value":"16"`, `"replicas":1`} {
		if !bytes.Contains(witnessRaw, []byte(retained)) {
			t.Fatalf("operational field %q was dropped: %s", retained, witnessRaw)
		}
	}

	witness, err := DecodeResourceSet(bytes.NewReader(witnessRaw))
	if err != nil {
		t.Fatal(err)
	}
	live := deepCopyMap(witness.Items[0])
	container := live["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	container["image"] = "ghcr.io/example/telemetry@sha256:" + strings.Repeat("9", 64)
	live["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"] = map[string]any{
		"fugue.pro/artifact-image":          container["image"],
		"fugue.pro/artifact-receipt-digest": "sha256:" + strings.Repeat("8", 64),
		"fugue.pro/release-plan-digest":     "sha256:" + strings.Repeat("7", 64),
		"fugue.pro/source-commit":           strings.Repeat("9", 40),
		"stable.example/template-key":       "keep",
	}
	if !ResourceDesiredSubset(witness.Items[0], live) {
		t.Fatal("exact operational predecessor with different rendered identity was rejected")
	}
	for name, mutate := range map[string]func(map[string]any){
		"manager": func(value map[string]any) {
			value["metadata"].(map[string]any)["labels"].(map[string]any)["app.kubernetes.io/managed-by"] = "other"
		},
		"env": func(value map[string]any) {
			value["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["env"].([]any)[0].(map[string]any)["value"] = "64"
		},
		"replicas": func(value map[string]any) { value["spec"].(map[string]any)["replicas"] = 2 },
	} {
		drifted := deepCopyMap(live)
		mutate(drifted)
		if ResourceDesiredSubset(witness.Items[0], drifted) {
			t.Fatalf("%s drift was accepted", name)
		}
	}
}

func TestPredecessorConvergenceAcceptsLegacyTelemetryWithoutRendererAnnotations(t *testing.T) {
	const source = "5a3b09c571601993367c50561b257dd6b9e743ca"
	const image = "ghcr.io/yym68686/fugue-telemetry-agent@sha256:6773f84b084d6808e147cea643becc90ece225972032cf6f7fd8b58988570700"
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"Deployment","metadata":{"annotations":{"fugue.pro/artifact-receipt-digest":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","fugue.pro/production-config-sha":"dbbe33daee539f0c38f94965177c2524889adaf5","fugue.pro/release-plan-digest":"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","fugue.pro/telemetry-ownership":"declarative"},"labels":{"app.kubernetes.io/component":"telemetry-agent","app.kubernetes.io/instance":"fugue","app.kubernetes.io/managed-by":"fugue-telemetry-declarative","app.kubernetes.io/name":"fugue"},"name":"fugue-fugue-telemetry-agent","namespace":"fugue-system"},"spec":{"replicas":1,"revisionHistoryLimit":3,"selector":{"matchLabels":{"app.kubernetes.io/component":"telemetry-agent","app.kubernetes.io/instance":"fugue","app.kubernetes.io/name":"fugue"}},"strategy":{"rollingUpdate":{"maxSurge":"25%","maxUnavailable":"25%"},"type":"RollingUpdate"},"template":{"metadata":{"annotations":{"fugue.pro/oci-revision":"` + source + `","fugue.pro/production-config-sha":"dbbe33daee539f0c38f94965177c2524889adaf5","fugue.pro/source-commit":"` + source + `"},"labels":{"app.kubernetes.io/component":"telemetry-agent","app.kubernetes.io/instance":"fugue","app.kubernetes.io/name":"fugue"}},"spec":{"containers":[{"env":[{"name":"FUGUE_OBSERVABILITY_BATCH_SIZE","value":"512"},{"name":"FUGUE_OBSERVABILITY_MEMORY_LIMIT_BYTES","value":"134217728"}],"image":"` + image + `","imagePullPolicy":"IfNotPresent","name":"telemetry-agent"}],"serviceAccountName":"fugue-fugue-sa","terminationGracePeriodSeconds":20}}}}],"kind":"ComponentResourceSet"}`)
	live := map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment",
		"metadata": map[string]any{
			"annotations": map[string]any{"fugue.pro/telemetry-ownership": "declarative", "helm.sh/resource-policy": "keep"},
			"labels":      map[string]any{"app.kubernetes.io/component": "telemetry-agent", "app.kubernetes.io/instance": "fugue", "app.kubernetes.io/managed-by": "fugue-telemetry-declarative", "app.kubernetes.io/name": "fugue", "helm.sh/chart": "fugue-0.1.0"},
			"name":        "fugue-fugue-telemetry-agent", "namespace": "fugue-system", "uid": "c456dfa2-f54a-4053-b832-4b205d1dcfcd", "resourceVersion": "68861966", "generation": 423,
		},
		"spec": map[string]any{
			"replicas": 1.0, "revisionHistoryLimit": 3.0,
			"selector": map[string]any{"matchLabels": map[string]any{"app.kubernetes.io/component": "telemetry-agent", "app.kubernetes.io/instance": "fugue", "app.kubernetes.io/name": "fugue"}},
			"strategy": map[string]any{"rollingUpdate": map[string]any{"maxSurge": "25%", "maxUnavailable": "25%"}, "type": "RollingUpdate"},
			"template": map[string]any{
				"metadata": map[string]any{"annotations": map[string]any{"fugue.pro/source-commit": source}, "labels": map[string]any{"app.kubernetes.io/component": "telemetry-agent", "app.kubernetes.io/instance": "fugue", "app.kubernetes.io/name": "fugue"}},
				"spec":     map[string]any{"containers": []any{map[string]any{"env": []any{map[string]any{"name": "FUGUE_OBSERVABILITY_BATCH_SIZE", "value": "512"}, map[string]any{"name": "FUGUE_OBSERVABILITY_MEMORY_LIMIT_BYTES", "value": "134217728"}}, "image": image, "imagePullPolicy": "IfNotPresent", "name": "telemetry-agent"}}, "serviceAccountName": "fugue-fugue-sa", "terminationGracePeriodSeconds": 20.0},
			},
		},
	}
	liveRaw, err := CanonicalJSON(live)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(liveRaw))
	decoder.UseNumber()
	if err := decoder.Decode(&live); err != nil {
		t.Fatal(err)
	}
	witnessRaw, err := PredecessorConvergenceManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	witnessSet, err := DecodeResourceSet(bytes.NewReader(witnessRaw))
	if err != nil {
		t.Fatal(err)
	}
	witness := witnessSet.Items[0]
	if !ResourceDesiredSubset(witness, live) {
		t.Fatal("real legacy Telemetry LKG did not satisfy the normalized predecessor witness")
	}
	withRendererAnnotation := deepCopyMap(witness)
	withRendererAnnotation["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]any)["fugue.pro/oci-revision"] = source
	if ResourceDesiredSubset(withRendererAnnotation, live) {
		t.Fatal("gen7 renderer-owned OCI annotation unexpectedly matched the legacy LKG")
	}
	for name, mutate := range map[string]func(map[string]any){
		"image": func(value map[string]any) {
			value["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["image"] = "ghcr.io/yym68686/fugue-telemetry-agent@sha256:" + string(bytes.Repeat([]byte{'0'}, 64))
		},
		"source": func(value map[string]any) {
			value["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]any)["fugue.pro/source-commit"] = string(bytes.Repeat([]byte{'0'}, 40))
		},
		"replicas": func(value map[string]any) { value["spec"].(map[string]any)["replicas"] = 2.0 },
		"env": func(value map[string]any) {
			value["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["env"].([]any)[0].(map[string]any)["value"] = "64"
		},
	} {
		drifted := deepCopyMap(live)
		mutate(drifted)
		if ResourceDesiredSubset(witness, drifted) {
			t.Fatalf("%s drift was accepted by predecessor convergence", name)
		}
	}
}

func TestReferencedRequiredSecretsReturnsNamesOnlyAndSkipsOptionalRefs(t *testing.T) {
	manifest := []byte(`{"apiVersion":"release.fugue.dev/v2","items":[{"apiVersion":"apps/v1","kind":"DaemonSet","metadata":{"name":"edge-worker","namespace":"fugue-system"},"spec":{"selector":{"matchLabels":{"app":"edge"}},"template":{"metadata":{"labels":{"app":"edge"}},"spec":{"containers":[{"env":[{"name":"TOKEN","valueFrom":{"secretKeyRef":{"key":"token","name":"edge-api"}}},{"name":"OPTIONAL","valueFrom":{"secretKeyRef":{"key":"value","name":"optional-config","optional":true}}}],"envFrom":[{"secretRef":{"name":"edge-env"}}],"image":"ghcr.io/example/edge@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","name":"edge"}],"imagePullSecrets":[{"name":"registry-auth"}],"volumes":[{"name":"reader","secret":{"secretName":"edge-reader"}}]}},"updateStrategy":{"type":"OnDelete"}}}],"kind":"ComponentResourceSet"}`)
	names, err := ReferencedRequiredSecrets(manifest)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"edge-api", "edge-env", "edge-reader", "registry-auth"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("required Secret names=%v want=%v", names, want)
	}
	if bytes.Contains([]byte(strings.Join(names, "\n")), []byte("token")) {
		t.Fatal("Secret key/value material escaped the name-only inventory")
	}
}

func TestClusterRBACResourceScopeIsExplicit(t *testing.T) {
	for _, tc := range []struct {
		kind, namespace string
		valid           bool
	}{
		{"ClusterRole", "", true}, {"ClusterRoleBinding", "", true}, {"ClusterRole", "control", false}, {"Role", "", false}, {"Role", "control", true}, {"Secret", "", false},
	} {
		_, err := resourceIdentity(map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": tc.kind, "metadata": map[string]any{"name": "cache-maintenance", "namespace": tc.namespace}})
		if (err == nil) != tc.valid {
			t.Fatalf("%s namespace=%q validity=%v: %v", tc.kind, tc.namespace, tc.valid, err)
		}
	}
}
