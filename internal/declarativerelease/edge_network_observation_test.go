package declarativerelease

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"fugue/internal/testkit"
	appsv1 "k8s.io/api/apps/v1"
)

func TestPublicFrontObservationMountsDoNotGrantWorkerActivationAuthority(t *testing.T) {
	raw, err := os.ReadFile("../../internal/edge/component/resources.inventory-producer.group.json")
	mustNoErr(t, err)
	group := edgeGroupFixture("gamma", "edge-group-metro-gamma")
	materialized, err := MaterializeManifestTemplate(raw, group.Worker.ManifestVariables)
	mustNoErr(t, err)
	set, err := DecodeResourceSet(strings.NewReader(string(materialized)))
	mustNoErr(t, err)
	checked := 0
	for _, item := range set.Items {
		if item["kind"] != "DaemonSet" {
			continue
		}
		pod := item["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		paths := map[string]string{}
		for _, rawVolume := range pod["volumes"].([]any) {
			volume := rawVolume.(map[string]any)
			if host, ok := volume["hostPath"].(map[string]any); ok {
				paths[stringField(volume, "name")] = stringField(host, "path")
			}
		}
		testkit.Require(t, !(paths["network-observations"] != "/var/lib/fugue/edge-owned/"+group.GroupID+"/network-observations" || paths["activation-state"] == paths["network-observations"]), "observation mount must be separate from activation authority", paths)
		for _, rawContainer := range pod["containers"].([]any) {
			container := rawContainer.(map[string]any)
			name := stringField(container, "name")
			if name != "edge" && name != "edge-front" {
				continue
			}
			enabled, mounted := false, false
			for _, rawEnv := range container["env"].([]any) {
				env := rawEnv.(map[string]any)
				if stringField(env, "name") == "FUGUE_EDGE_FRONT_NETWORK_SOCKET" {
					enabled = stringField(env, "value") == "/var/run/fugue-network/front.sock"
				}
			}
			for _, rawMount := range container["volumeMounts"].([]any) {
				mount := rawMount.(map[string]any)
				if stringField(mount, "name") == "network-observations" {
					readOnly, _ := mount["readOnly"].(bool)
					mounted = stringField(mount, "mountPath") == "/var/run/fugue-network" && readOnly == (name == "edge")
				}
			}
			testkit.Require(t, !(!enabled || !mounted), "Front must own observation directory, worker may only connect", name)
			checked++
		}
	}
	testkit.Require(t, checked == 3, "incomplete Front and worker-slot coverage", checked)
}

func TestPublicFrontObservationManifestSurvivesKubernetesSerialization(t *testing.T) {
	raw, err := os.ReadFile("../../internal/edge/component/resources.inventory-producer.group.json")
	mustNoErr(t, err)
	group := edgeGroupFixture("gamma", "edge-group-metro-gamma")
	materialized, err := MaterializeManifestTemplate(raw, group.Worker.ManifestVariables)
	mustNoErr(t, err)
	set, err := DecodeResourceSet(bytes.NewReader(materialized))
	mustNoErr(t, err)
	for _, desired := range set.Items {
		if desired["kind"] != "DaemonSet" {
			continue
		}
		encoded, _ := json.Marshal(desired)
		var typed appsv1.DaemonSet
		mustNoErr(t, json.Unmarshal(encoded, &typed))
		returned, _ := json.Marshal(typed)
		var actual map[string]any
		decoder := json.NewDecoder(bytes.NewReader(returned))
		decoder.UseNumber()
		mustNoErr(t, decoder.Decode(&actual))
		if mismatch := ResourceDesiredMismatch(desired, actual); mismatch != "" {
			t.Fatal("server serialization creates false convergence failure", mismatch)
		}
	}
}
