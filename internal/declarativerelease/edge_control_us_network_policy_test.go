package declarativerelease

import (
	"bytes"
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"strings"
	"testing"
)

func TestEdgeControlUSNetworkPolicyAddsOnlyExactAuthorityReaders(t *testing.T) {
	baseFile, err := os.Open("../../deploy/releases/components.json")
	mustNoErr(t, err)
	base, err := DecodeRegistry(baseFile)
	closeErr := baseFile.Close()
	testkit.Requiref(t, !(err != nil || closeErr != nil), "decode base registry: %v close: %v", err, closeErr)
	edgeFile, err := os.Open("../../deploy/releases/edge-groups.json")
	mustNoErr(t, err)
	edge, err := DecodeEdgeGroupRegistry(edgeFile)
	closeErr = edgeFile.Close()
	testkit.Requiref(t, !(err != nil || closeErr != nil), "decode edge registry: %v close: %v", err, closeErr)
	var us *EdgeGroup
	for index := range edge.Groups {
		if edge.Groups[index].ID == "us" {
			us = &edge.Groups[index]
			break
		}
	}
	testkit.Requiref(t, !(us == nil || us.Control.ManifestPath != "internal/edgecontrol/component/resources.authority.us.json"), "US Edge Control does not use the production-verified API authority manifest: %+v", us)

	sharedPath := "internal/edgecontrol/component/resources.authority.group.json"
	sharedItems := materializedResourceSetItems(t, sharedPath, us.Control.ManifestVariables)
	usItems := materializedResourceSetItems(t, us.Control.ManifestPath, us.Control.ManifestVariables)
	testkit.Requiref(t, len(sharedItems) == len(usItems), "US authority prerequisite changed resource count: shared=%d US=%d", len(sharedItems), len(usItems))
	for index := range sharedItems {
		if sharedItems[index]["kind"] == "Service" {
			copyUS := cloneJSONMap(t, usItems[index])
			spec := copyUS["spec"].(map[string]any)
			ports := spec["ports"].([]any)
			want := map[string]any{"name": "worker-tls", "port": json.Number("8443"), "protocol": "TCP", "targetPort": "worker-tls"}
			testkit.Requiref(t, !(len(ports) != 2 || !equalCanonicalJSON(ports[1], want)), "US authority must add a separate Worker TLS port: %v", ports)
			spec["ports"] = ports[:1]
			testkit.Require(t, equalCanonicalJSON(copyUS, sharedItems[index]), "original US Service or its selector changed")
			continue
		}
		if sharedItems[index]["kind"] != "NetworkPolicy" {
			if sharedItems[index]["kind"] != "Deployment" {
				testkit.Requiref(t, reflect.DeepEqual(sharedItems[index], usItems[index]), "US authority prerequisite changed non-NetworkPolicy resource %d", index)
				continue
			}
			sharedContainer := sharedItems[index]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
			usContainer := usItems[index]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
			sharedResources := sharedContainer["resources"].(map[string]any)
			usResources := usContainer["resources"].(map[string]any)
			if got := usResources["limits"].(map[string]any)["cpu"]; got != "2" {
				t.Fatalf("US Control CPU limit=%v, want 2", got)
			}
			if got := usResources["requests"].(map[string]any)["cpu"]; got != "100m" {
				t.Fatalf("US Control CPU request=%v, want 100m", got)
			}
			if got := usResources["limits"].(map[string]any)["memory"]; got != "2Gi" {
				t.Fatalf("US Control memory limit=%v, want 2Gi", got)
			}
			if got := usResources["requests"].(map[string]any)["memory"]; got != "512Mi" {
				t.Fatalf("US Control memory request=%v, want 512Mi", got)
			}
			copyUS := cloneJSONMap(t, usItems[index])
			copyPod := copyUS["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			basePod := sharedItems[index]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			copyContainer := copyPod["containers"].([]any)[0].(map[string]any)
			stripWorkerTLSProjection(t, copyPod, basePod, "edge-control-us", "r2")
			var copiedEnv []any
			memoryBudget := ""
			compressedStateWrites := 0
			bootstrapAddresses := 0
			for _, raw := range copyContainer["env"].([]any) {
				env := raw.(map[string]any)
				if env["name"] == "FUGUE_EDGE_CONTROL_AUTHORITY_RECONCILE_INTERVAL" {
					testkit.Requiref(t, reflect.DeepEqual(env, map[string]any{"name": "FUGUE_EDGE_CONTROL_AUTHORITY_RECONCILE_INTERVAL", "value": "10s"}), "US authority reconcile interval configuration=%v", env)
					// The production interval is intentionally shorter than
					// the generic template; keep all other fields exact.
					env["value"] = "30s"
				}
				if env["name"] == "GOMEMLIMIT" {
					memoryBudget, _ = env["value"].(string)
					continue
				}
				if env["name"] == "FUGUE_EDGE_CONTROL_COMPRESS_STATE_WRITES" {
					testkit.Requiref(t, reflect.DeepEqual(env, map[string]any{"name": "FUGUE_EDGE_CONTROL_COMPRESS_STATE_WRITES", "value": "true"}), "US compressed state writes configuration=%v", env)
					compressedStateWrites++
					continue
				}
				if env["name"] == "FUGUE_EDGE_CONTROL_ROUTE_INTENT_BOOTSTRAP_IP" {
					testkit.Requiref(t, reflect.DeepEqual(env, map[string]any{"name": "FUGUE_EDGE_CONTROL_ROUTE_INTENT_BOOTSTRAP_IP", "value": "10.43.125.37"}), "US route-intent bootstrap must bind the installed API TLS Service: %v", env)
					bootstrapAddresses++
					continue
				}
				copiedEnv = append(copiedEnv, raw)
			}
			testkit.Requiref(t, memoryBudget == "1400MiB", "US Go memory budget=%q", memoryBudget)
			testkit.Requiref(t, compressedStateWrites == 1, "US compressed state writes entries=%d, want 1", compressedStateWrites)
			testkit.Requiref(t, bootstrapAddresses == 1, "US route-intent bootstrap entries=%d, want 1", bootstrapAddresses)
			copyContainer["env"] = copiedEnv
			copyResources := copyContainer["resources"].(map[string]any)
			copyResources["limits"].(map[string]any)["cpu"] = sharedResources["limits"].(map[string]any)["cpu"]
			copyResources["requests"].(map[string]any)["cpu"] = sharedResources["requests"].(map[string]any)["cpu"]
			copyResources["limits"].(map[string]any)["memory"] = sharedResources["limits"].(map[string]any)["memory"]
			copyResources["requests"].(map[string]any)["memory"] = sharedResources["requests"].(map[string]any)["memory"]
			got, gotErr := CanonicalJSON(copyUS)
			wantRaw, wantErr := CanonicalJSON(sharedItems[index])
			testkit.Requiref(t, !(gotErr != nil || wantErr != nil || !bytes.Equal(got, wantRaw)), "US authority prerequisite changed non-NetworkPolicy resource %d: got=%s want=%s errors=%v/%v", index, got, wantRaw, gotErr, wantErr)
			continue
		}
		sharedSpec := sharedItems[index]["spec"].(map[string]any)
		usSpec := usItems[index]["spec"].(map[string]any)
		sharedIngress := sharedSpec["ingress"].([]any)
		usIngress := usSpec["ingress"].([]any)
		testkit.Requiref(t, !(len(usIngress) != len(sharedIngress)+2 || !reflect.DeepEqual(usIngress[:len(sharedIngress)], sharedIngress)), "US NetworkPolicy changed existing ingress rules: shared=%#v US=%#v", sharedIngress, usIngress)
		want := map[string]any{
			"from": []any{map[string]any{
				"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "fugue-system"}},
				"podSelector":       map[string]any{"matchLabels": map[string]any{"fugue.io/edge-control-route-intent-tls": "true"}},
			}},
			"ports": []any{map[string]any{"port": json.Number("8092"), "protocol": "TCP"}},
		}
		if !reflect.DeepEqual(usIngress[len(sharedIngress)], want) {
			t.Fatalf("US API authority reader ingress=%#v, want %#v", usIngress[len(sharedIngress)], want)
		}
		workerRead := map[string]any{
			"from": []any{map[string]any{
				"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "fugue-system"}},
				"podSelector": map[string]any{"matchLabels": map[string]any{
					"fugue.io/edge-control-client": "true", "fugue.io/edge-group-id": "edge-group-country-us",
				}},
			}},
			"ports": []any{map[string]any{"port": json.Number("8443"), "protocol": "TCP"}},
		}
		if !reflect.DeepEqual(usIngress[len(sharedIngress)+1], workerRead) {
			t.Fatalf("US Worker TLS port allowed an unexpected peer: %#v", usIngress[len(sharedIngress)+1])
		}
		copyUS := cloneJSONMap(t, usItems[index])
		copyUS["spec"].(map[string]any)["ingress"] = sharedIngress
		got, gotErr := CanonicalJSON(copyUS)
		wantRaw, wantErr := CanonicalJSON(sharedItems[index])
		testkit.Requiref(t, !(gotErr != nil || wantErr != nil || !bytes.Equal(got, wantRaw)), "US NetworkPolicy changed fields outside the one API ingress rule: got=%s want=%s errors=%v/%v", got, wantRaw, gotErr, wantErr)
	}

	intentFile, err := os.Open("../../" + us.Control.IntentPath)
	mustNoErr(t, err)
	intent, err := DecodeIntent(intentFile)
	closeErr = intentFile.Close()
	testkit.Requiref(t, !(err != nil || closeErr != nil), "decode US intent: %v close: %v", err, closeErr)
	// Runtime predecessors advance on every release. Validate the binding
	// contract here; the exact commit/image CAS is checked by the release plan
	// and Guardian against production, not a frozen historical test constant.
	testkit.Requiref(t, !(intent.Generation <= 0 || !shaPattern.MatchString(intent.ExpectedPreviousConfigSHA) || !intent.ExpectedPreviousPresent ||
		intent.ExpectedPreviousManifestSHA != intent.ExpectedPreviousConfigSHA || intent.ExpectedPreviousOCIRevision != intent.ExpectedPreviousConfigSHA ||
		!digestPattern.MatchString(intent.ExpectedPreviousImageDigest) ||
		(intent.SupersedesFailedConfigSHA != "" && !shaPattern.MatchString(intent.SupersedesFailedConfigSHA)) || us.Control.Delivery.Writer != "guardian" || us.Control.Delivery.Group != "us" || us.Control.Delivery.DependencyService != "fugue-fugue"), "US Edge Control intent does not bind a complete production predecessor: %+v", intent)
	registry, err := MergeEdgeGroupRegistry(base, edge)
	mustNoErr(t, err)
	plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{"deploy/releases/edge-groups.json", us.Control.IntentPath})
	mustNoErr(t, err)
	prior := intent
	lkgSHA := intent.ExpectedPreviousConfigSHA
	prior.Generation = intent.Generation - 1
	failed := intent
	if intent.SupersedesFailedConfigSHA != "" {
		failed.Generation = intent.Generation - 1
		failed.SupersedesFailedConfigSHA = ""
		prior = failed
		lkgSHA = intent.SupersedesFailedConfigSHA
	}
	bound, err := BindIntents(registry, plan, map[string]Intent{us.Control.ID: intent}, map[string]Intent{us.Control.ID: prior}, map[string]string{us.Control.ID: lkgSHA}, SupersededIntents{us.Control.ID: {intent.SupersedesFailedConfigSHA: failed}})
	testkit.Requiref(t, !(err != nil || len(bound.Releases) != 1 || bound.Releases[0].ComponentID != "edge-control-us"), "US Edge Control prerequisite planner expanded: releases=%+v err=%v", bound.Releases, err)
}

func stripWorkerTLSProjection(t *testing.T, pod, base map[string]any, authority, generation string) {
	t.Helper()
	const out = "/var/run/fugue-worker-tls"
	const input = "/var/run/fugue-worker-tls-input"
	container := pod["containers"].([]any)[0].(map[string]any)
	inits := pod["initContainers"].([]any)
	baseInits := base["initContainers"].([]any)
	testkit.Require(t, !(len(inits) != len(baseInits)+1 || !equalCanonicalJSON(inits[:len(baseInits)], baseInits)), "TLS projection must keep all existing init containers unchanged")
	init := inits[len(baseInits)].(map[string]any)
	testkit.Require(t, !(init["name"] != "worker-tls-projection" || !immutableImageRef(stringField(init, "image"))), "TLS projection must have its own named init container and pinned image")
	strip := func(obj map[string]any, key string, want ...any) {
		t.Helper()
		values := obj[key].([]any)
		testkit.Requiref(t, !(len(values) < len(want) || !equalCanonicalJSON(values[len(values)-len(want):], want)), "Worker TLS %s suffix differs: %v", key, values)
		obj[key] = values[:len(values)-len(want)]
	}
	strip(container, "env",
		map[string]any{"name": "FUGUE_EDGE_CONTROL_WORKER_TLS_BIND_ADDR", "value": "0.0.0.0:8443"},
		map[string]any{"name": "FUGUE_EDGE_CONTROL_WORKER_TLS_PROJECTION_DIR", "value": out},
		map[string]any{"name": "FUGUE_EDGE_CONTROL_WORKER_TLS_SERVER_NAME", "value": authority + ".fugue-system.svc"},
	)
	strip(container, "ports", map[string]any{"name": "worker-tls", "protocol": "TCP", "containerPort": json.Number("8443")})
	strip(container, "volumeMounts", map[string]any{"name": "worker-authority-tls", "mountPath": out, "readOnly": true})
	testkit.Require(t, equalCanonicalJSON(init["volumeMounts"], []any{
		map[string]any{"name": "worker-authority-tls-input", "mountPath": input, "readOnly": true},
		map[string]any{"name": "worker-authority-tls", "mountPath": out},
	}), "TLS projection must not mount unrelated authority state")
	baseInit := baseInits[0].(map[string]any)
	testkit.Require(t, equalCanonicalJSON(init["securityContext"], baseInit["securityContext"]), "TLS projection must preserve the restricted init security context")
	volumes := pod["volumes"].([]any)
	source := volumes[len(volumes)-1].(map[string]any)
	secret := source["secret"].(map[string]any)
	expectedFiles := []any{
		map[string]any{"key": "ca.crt", "path": "ca.crt"},
		map[string]any{"key": "tls.crt", "path": "tls.crt"},
		map[string]any{"key": "tls.key", "path": "tls.key"},
	}
	testkit.Require(t, !(source["name"] != "worker-authority-tls-input" || secret["secretName"] != authority+"-worker-tls-"+generation ||
		!equalCanonicalJSON(secret["defaultMode"], json.Number("256")) || !reflect.DeepEqual(secret["items"], expectedFiles) || secret["optional"] != nil ||
		!reflect.DeepEqual(volumes[len(volumes)-2], map[string]any{"name": "worker-authority-tls", "emptyDir": map[string]any{"medium": "Memory", "sizeLimit": "1Mi"}})), "Worker TLS requires the exact private, generation-specific Secret and memory-only projection")
	pod["volumes"] = volumes[:len(volumes)-2]
	command := init["command"].([]any)
	baseCommand := baseInit["command"].([]any)
	testkit.Require(t, !(len(command) != 3 || !reflect.DeepEqual(command[:2], baseCommand[:2])), "TLS projection must use the fixed init shell")
	script, ok := command[2].(string)
	testkit.Require(t, !(!ok || strings.Contains(script, baseCommand[2].(string)) || !strings.Contains(script, `chmod 0400 "$generation/$file"`) ||
		!strings.Contains(script, `chown 65532:65532 "$generation/$file"`) || !strings.Contains(script, `ln -sfn "${generation##*/}" "$output/..data"`)), "the non-root server must receive the private key as an owner-only file")
	pod["initContainers"] = baseInits
}

func equalCanonicalJSON(left, right any) bool {
	a, errA := CanonicalJSON(left)
	b, errB := CanonicalJSON(right)
	return errA == nil && errB == nil && bytes.Equal(a, b)
}

func materializedResourceSetItems(t *testing.T, path string, variables map[string]string) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile("../../" + path)
	mustNoErr(t, err)
	raw, err = MaterializeManifestTemplate(raw, variables)
	mustNoErr(t, err)
	set, err := DecodeResourceSet(bytes.NewReader(raw))
	mustNoErr(t, err)
	return set.Items
}

func cloneJSONMap(t *testing.T, value map[string]any) map[string]any {
	t.Helper()
	raw, err := CanonicalJSON(value)
	mustNoErr(t, err)
	var result map[string]any
	mustNoErr(t, decodeStrict(bytes.NewReader(raw), &result))
	return result
}
