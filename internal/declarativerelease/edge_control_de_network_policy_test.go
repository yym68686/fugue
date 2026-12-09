package declarativerelease

import (
	"encoding/json"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"testing"
)

func TestEdgeControlDEStagesDNSIndependentWorkerTLS(t *testing.T) {
	registryFile, err := os.Open("../../deploy/releases/edge-groups.json")
	mustNoErr(t, err)
	defer registryFile.Close()
	registry, err := DecodeEdgeGroupRegistry(registryFile)
	mustNoErr(t, err)
	var de, us *EdgeGroup
	for index := range registry.Groups {
		switch registry.Groups[index].ID {
		case "de":
			de = &registry.Groups[index]
		case "us":
			us = &registry.Groups[index]
		}
	}
	testkit.Require(t, !(de == nil || us == nil), "DE or US Edge group is absent")
	testkit.Requiref(t, de.Control.ManifestPath == "internal/edgecontrol/component/resources.authority.de.json", "DE Edge Control manifest path=%q", de.Control.ManifestPath)
	deIngress := materializedNetworkPolicyIngress(t, de.Control.ManifestPath, de.Control.ManifestVariables)
	sharedIngress := materializedNetworkPolicyIngress(t, "internal/edgecontrol/component/resources.authority.group.json", de.Control.ManifestVariables)
	importerRule := map[string]any{
		"from": []any{map[string]any{
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "fugue-system"}},
			"podSelector":       map[string]any{"matchLabels": map[string]any{"fugue.io/edge-authority-importer": "true"}},
		}},
		"ports": []any{map[string]any{"port": float64(8092), "protocol": "TCP"}},
	}
	importerRules := 0
	for _, rawRule := range sharedIngress {
		if reflect.DeepEqual(rawRule, importerRule) {
			importerRules++
		}
	}
	testkit.Requiref(t, importerRules == 1, "shared Edge Control NetworkPolicy importer rules=%d want=1: %#v", importerRules, sharedIngress)
	testkit.Requiref(t, !(len(deIngress) != len(sharedIngress)+2 || !reflect.DeepEqual(deIngress[:len(sharedIngress)], sharedIngress)), "DE NetworkPolicy changed existing ingress rules: DE=%#v shared=%#v", deIngress, sharedIngress)
	want := map[string]any{
		"from": []any{map[string]any{
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "fugue-system"}},
			"podSelector":       map[string]any{"matchLabels": map[string]any{"fugue.io/edge-control-route-intent-tls": "true"}},
		}},
		"ports": []any{map[string]any{"port": float64(8092), "protocol": "TCP"}},
	}
	if !reflect.DeepEqual(deIngress[len(sharedIngress)], want) {
		t.Fatalf("DE API authority reader ingress=%#v, want %#v", deIngress[len(sharedIngress)], want)
	}
	workerRule := map[string]any{
		"from": []any{map[string]any{
			"namespaceSelector": map[string]any{"matchLabels": map[string]any{"kubernetes.io/metadata.name": "fugue-system"}},
			"podSelector": map[string]any{"matchLabels": map[string]any{
				"fugue.io/edge-control-client": "true", "fugue.io/edge-group-id": de.Control.ManifestVariables["GROUP_ID"],
			}},
		}},
		"ports": []any{map[string]any{"port": float64(8443), "protocol": "TCP"}},
	}
	if !reflect.DeepEqual(deIngress[len(sharedIngress)+1], workerRule) {
		t.Fatalf("DE Worker TLS ingress must be limited to its exact group: %#v", deIngress[len(sharedIngress)+1])
	}
	baseItems := materializedResourceSetItems(t, "internal/edgecontrol/component/resources.authority.group.json", de.Control.ManifestVariables)
	deItems := materializedResourceSetItems(t, de.Control.ManifestPath, de.Control.ManifestVariables)
	for i, item := range deItems {
		switch item["kind"] {
		case "Deployment":
			pod := item["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			basePod := baseItems[i]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
			stripWorkerTLSProjection(t, pod, basePod, "edge-control-de", "r3")
			container := pod["containers"].([]any)[0].(map[string]any)
			env := container["env"].([]any)
			if !reflect.DeepEqual(env[len(env)-1], map[string]any{
				"name": "FUGUE_EDGE_CONTROL_ROUTE_INTENT_BOOTSTRAP_IP", "value": "10.43.125.37",
			}) {
				t.Fatal("DE must use the verified API TLS ClusterIP without changing its server name")
			}
			compressionEntries := 0
			for _, raw := range env {
				entry := raw.(map[string]any)
				if entry["name"] != "FUGUE_EDGE_CONTROL_COMPRESS_STATE_WRITES" {
					continue
				}
				testkit.Require(t, reflect.DeepEqual(entry, map[string]any{"name": "FUGUE_EDGE_CONTROL_COMPRESS_STATE_WRITES", "value": "true"}), "DE must preserve the authority ledger using the bounded compressed format")
				compressionEntries++
			}
			if compressionEntries != 1 {
				t.Fatalf("DE compressed state writes declarations=%d, want 1", compressionEntries)
			}
		case "Service":
			spec := item["spec"].(map[string]any)
			ports := spec["ports"].([]any)
			workerPort := map[string]any{"name": "worker-tls", "port": json.Number("8443"), "protocol": "TCP", "targetPort": "worker-tls"}
			if len(ports) != 2 || !reflect.DeepEqual(ports[1], workerPort) {
				t.Fatalf("DE requires a dedicated Worker TLS port: %v", ports)
			}
			spec["ports"] = ports[:1]
			if !equalCanonicalJSON(item, baseItems[i]) {
				t.Fatal("DE original Service or selector changed")
			}
		}
	}
}

func materializedNetworkPolicyIngress(t *testing.T, path string, variables map[string]string) []any {
	t.Helper()
	raw, err := os.ReadFile("../../" + path)
	mustNoErr(t, err)
	raw, err = MaterializeManifestTemplate(raw, variables)
	mustNoErr(t, err)
	var set struct {
		Items []map[string]any `json:"items"`
	}
	mustNoErr(t, json.Unmarshal(raw, &set))
	for _, item := range set.Items {
		if item["kind"] != "NetworkPolicy" {
			continue
		}
		spec, _ := item["spec"].(map[string]any)
		ingress, _ := spec["ingress"].([]any)
		return ingress
	}
	t.Fatal("NetworkPolicy is absent")
	return nil
}
