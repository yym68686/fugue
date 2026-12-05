package declarativerelease

import (
	"encoding/json"
	"os"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
)

func TestTelemetryCheckpointReleaseSharesOneRetainedVolumeWithoutAReadinessDeadlock(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/telemetry/resources.json")
	if err != nil {
		t.Fatal(err)
	}
	var set struct{ Items []json.RawMessage }
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatal(err)
	}
	var workload appsv1.Deployment
	var volume corev1.PersistentVolumeClaim
	for _, item := range set.Items {
		var resource struct{ Kind string }
		if err := json.Unmarshal(item, &resource); err != nil {
			t.Fatal(err)
		}
		switch resource.Kind {
		case "Deployment":
			err = json.Unmarshal(item, &workload)
		case "PersistentVolumeClaim":
			err = json.Unmarshal(item, &volume)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if volume.Name == "" || volume.Namespace != workload.Namespace ||
		volume.Annotations["fugue.pro/release-retain-on-rollback"] != "true" ||
		len(volume.Spec.AccessModes) != 1 || volume.Spec.AccessModes[0] != corev1.ReadWriteOnce {
		t.Fatal("checkpoint release requires one retained RWO claim in the collector namespace")
	}
	template := workload.Spec.Template
	if template.Spec.NodeSelector["kubernetes.io/hostname"] == "" ||
		template.Spec.NodeSelector["node.longhorn.io/create-default-disk"] != "true" {
		t.Fatal("retained Longhorn checkpoint collector must target a declared storage node; the claim alone does not constrain placement")
	}
	affinity := template.Spec.Affinity
	if affinity == nil || affinity.PodAffinity == nil ||
		len(affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatal("rolling collector must share its RWO attachment with a mounted predecessor")
	}
	term := affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0]
	if term.TopologyKey != "kubernetes.io/hostname" || term.LabelSelector == nil ||
		term.LabelSelector.MatchLabels["fugue.pro/telemetry-checkpoint-volume"] != "enabled" {
		t.Fatal("affinity must specifically select peers using the checkpoint volume")
	}
	for key, value := range term.LabelSelector.MatchLabels {
		if template.Labels[key] != value {
			t.Fatalf("Pod does not match its own first-Pod affinity: %s", key)
		}
	}
	for _, container := range template.Spec.Containers {
		if container.Name != "telemetry-agent" {
			continue
		}
		env := map[string]string{}
		for _, setting := range container.Env {
			env[setting.Name] = setting.Value
		}
		if mode := env["FUGUE_TELEMETRY_LOG_CHECKPOINT_WRITE_MODE"]; mode != "lease" && mode != "" {
			t.Fatal("invalid checkpoint write mode")
		}
		if probe := container.ReadinessProbe; probe == nil || probe.HTTPGet == nil || probe.HTTPGet.Path != "/readyz" {
			t.Fatal("HTTP readiness must remain independent of collector lease ownership")
		}
		for _, mount := range container.VolumeMounts {
			if mount.MountPath == "" || mount.MountPath != env["FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY"] || mount.ReadOnly {
				continue
			}
			for _, source := range template.Spec.Volumes {
				if source.Name == mount.Name && source.PersistentVolumeClaim != nil &&
					source.PersistentVolumeClaim.ClaimName == volume.Name && !source.PersistentVolumeClaim.ReadOnly {
					return
				}
			}
		}
	}
	t.Fatal("collector has no writable mount backed by its retained checkpoint claim")
}
