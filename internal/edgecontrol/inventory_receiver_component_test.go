package edgecontrol

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"fugue/internal/declarativerelease"
)

type inventoryReceiverResourceSet struct {
	APIVersion string                            `json:"apiVersion"`
	Kind       string                            `json:"kind"`
	Items      []inventoryReceiverResourceObject `json:"items"`
}

type inventoryReceiverResourceObject struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name      string            `json:"name"`
		Namespace string            `json:"namespace"`
		Labels    map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec json.RawMessage `json:"spec"`
}

type inventoryReceiverDeploymentSpec struct {
	Replicas int `json:"replicas"`
	Strategy struct {
		Type string `json:"type"`
	} `json:"strategy"`
	Template struct {
		Metadata struct {
			Labels      map[string]string `json:"labels"`
			Annotations map[string]string `json:"annotations"`
		} `json:"metadata"`
		Spec struct {
			AutomountServiceAccountToken bool              `json:"automountServiceAccountToken"`
			ServiceAccountName           string            `json:"serviceAccountName"`
			NodeSelector                 map[string]string `json:"nodeSelector"`
			Tolerations                  []struct {
				Effect   string `json:"effect"`
				Key      string `json:"key"`
				Operator string `json:"operator"`
				Value    string `json:"value,omitempty"`
			} `json:"tolerations"`
			InitContainers []struct {
				Name            string   `json:"name"`
				Image           string   `json:"image"`
				Command         []string `json:"command"`
				SecurityContext struct {
					AllowPrivilegeEscalation bool `json:"allowPrivilegeEscalation"`
					ReadOnlyRootFilesystem   bool `json:"readOnlyRootFilesystem"`
					RunAsNonRoot             bool `json:"runAsNonRoot"`
					RunAsUser                int  `json:"runAsUser"`
					RunAsGroup               int  `json:"runAsGroup"`
					Capabilities             struct {
						Add  []string `json:"add"`
						Drop []string `json:"drop"`
					} `json:"capabilities"`
				} `json:"securityContext"`
				VolumeMounts []struct {
					Name      string `json:"name"`
					MountPath string `json:"mountPath"`
				} `json:"volumeMounts"`
			} `json:"initContainers"`
			Containers []struct {
				Name  string `json:"name"`
				Image string `json:"image"`
				Env   []struct {
					Name  string `json:"name"`
					Value string `json:"value"`
				} `json:"env"`
				VolumeMounts []struct {
					Name      string `json:"name"`
					MountPath string `json:"mountPath"`
					ReadOnly  bool   `json:"readOnly"`
				} `json:"volumeMounts"`
			} `json:"containers"`
			Volumes []struct {
				Name                  string `json:"name"`
				PersistentVolumeClaim *struct {
					ClaimName string `json:"claimName"`
				} `json:"persistentVolumeClaim,omitempty"`
				Secret *struct {
					SecretName  string `json:"secretName"`
					DefaultMode int    `json:"defaultMode"`
				} `json:"secret,omitempty"`
			} `json:"volumes"`
		} `json:"spec"`
	} `json:"template"`
}

func TestInventoryReceiverTemplateIsolatesIndependentGroups(t *testing.T) {
	t.Parallel()
	template, err := os.ReadFile("component/resources.authority.group.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range []struct{ id, other string }{{"alpha", "beta"}, {"beta", "alpha"}} {
		groupID := "edge-group-fixture-" + group.id
		controlName := "edge-control-" + group.id
		materialized, err := declarativerelease.MaterializeManifestTemplate(template, map[string]string{
			"API_ROUTE_CA_SECRET":          "route-ca-" + group.id,
			"CONTROL_NAME":                 controlName,
			"GROUP":                        group.id,
			"GROUP_ID":                     groupID,
			"INVENTORY_WRITER_SECRET":      "fugue-edge-control-inventory-writer-" + group.id,
			"READER_SECRET":                "reader-" + group.id,
			"RECOVERY_SECRET":              "recovery-" + group.id,
			"ROUTE_INTENT_IDENTITY_SECRET": "route-identity-" + group.id,
			"SIGNING_SECRET":               "signing-" + group.id,
		})
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(materialized, []byte("edge-group-fixture-"+group.other)) ||
			bytes.Contains(materialized, []byte("edge-control-"+group.other)) {
			t.Fatalf("group %s shares resources with group %s", group.id, group.other)
		}
		validateInventoryReceiverResourceSet(t, materialized, groupID, group.id)
	}
}

func validateInventoryReceiverResourceSet(t *testing.T, raw []byte, groupID, country string) {
	t.Helper()
	if bytes.Contains(raw, []byte("fugue-artifact://edge-worker")) || bytes.Contains(raw, []byte("registry.invalid")) ||
		bytes.Contains(raw, []byte("@@")) {
		t.Fatalf("%s resource set crosses its control artifact/group boundary", groupID)
	}
	var set inventoryReceiverResourceSet
	if err := json.Unmarshal(raw, &set); err != nil {
		t.Fatal(err)
	}
	if set.APIVersion != "release.fugue.dev/v2" || set.Kind != "ComponentResourceSet" || len(set.Items) != 6 {
		t.Fatalf("%s resource set header/items=%+v", groupID, set)
	}
	expectedNames := map[string]bool{
		"Deployment/edge-control-" + country:                       false,
		"NetworkPolicy/edge-control-" + country:                    false,
		"PodDisruptionBudget/edge-control-" + country:              false,
		"PersistentVolumeClaim/edge-control-" + country + "-state": false,
		"Service/edge-control-" + country:                          false,
		"ServiceAccount/edge-control-" + country:                   false,
	}
	for _, object := range set.Items {
		identity := object.Kind + "/" + object.Metadata.Name
		if _, exists := expectedNames[identity]; !exists || expectedNames[identity] || object.Metadata.Namespace != "fugue-system" {
			t.Fatalf("%s unexpected/duplicate object %s", groupID, identity)
		}
		expectedNames[identity] = true
		if object.Kind != "Deployment" {
			continue
		}
		var deployment inventoryReceiverDeploymentSpec
		if err := json.Unmarshal(object.Spec, &deployment); err != nil {
			t.Fatal(err)
		}
		if deployment.Replicas != 1 || deployment.Strategy.Type != "Recreate" || deployment.Template.Spec.AutomountServiceAccountToken ||
			deployment.Template.Spec.ServiceAccountName != "edge-control-"+country ||
			deployment.Template.Spec.NodeSelector["fugue.io/location-country-code"] != country ||
			deployment.Template.Metadata.Labels["fugue.io/edge-group-id"] != groupID ||
			deployment.Template.Metadata.Annotations["fugue.pro/edge-control-authority"] != "group-scoped" ||
			deployment.Template.Metadata.Annotations["fugue.pro/edge-control-publication"] != "group-cas" || len(deployment.Template.Spec.Containers) != 1 ||
			len(deployment.Template.Spec.Tolerations) != 1 || deployment.Template.Spec.Tolerations[0].Key != "fugue.io/tenant" ||
			deployment.Template.Spec.Tolerations[0].Operator != "Exists" || deployment.Template.Spec.Tolerations[0].Effect != "NoSchedule" ||
			deployment.Template.Spec.Tolerations[0].Value != "" {
			t.Fatalf("%s deployment is not a group-local authority: %+v", groupID, deployment)
		}
		if len(deployment.Template.Spec.InitContainers) != 1 {
			t.Fatalf("%s state permission initializer is missing", groupID)
		}
		initializer := deployment.Template.Spec.InitContainers[0]
		if initializer.Name != "state-permissions" || initializer.Image != "fugue-artifact://edge-control" ||
			len(initializer.Command) != 3 || initializer.Command[0] != "/bin/sh" || initializer.Command[1] != "-ceu" ||
			initializer.Command[2] != "chmod 0770 /var/lib/fugue-edge-control && chown 65532:65532 /var/lib/fugue-edge-control" ||
			initializer.SecurityContext.AllowPrivilegeEscalation || !initializer.SecurityContext.ReadOnlyRootFilesystem ||
			initializer.SecurityContext.RunAsNonRoot || initializer.SecurityContext.RunAsUser != 0 || initializer.SecurityContext.RunAsGroup != 0 ||
			len(initializer.SecurityContext.Capabilities.Drop) != 1 || initializer.SecurityContext.Capabilities.Drop[0] != "ALL" ||
			len(initializer.SecurityContext.Capabilities.Add) != 2 || initializer.SecurityContext.Capabilities.Add[0] != "CHOWN" || initializer.SecurityContext.Capabilities.Add[1] != "FOWNER" ||
			len(initializer.VolumeMounts) != 1 || initializer.VolumeMounts[0].Name != "authority-state" || initializer.VolumeMounts[0].MountPath != "/var/lib/fugue-edge-control" {
			t.Fatalf("%s state permission initializer drifted: %+v", groupID, initializer)
		}
		container := deployment.Template.Spec.Containers[0]
		if container.Name != "edge-control" || container.Image != "fugue-artifact://edge-control" {
			t.Fatalf("%s deployment artifact drift: %+v", groupID, container)
		}
		environment := make(map[string]string, len(container.Env))
		for _, variable := range container.Env {
			environment[variable.Name] = variable.Value
		}
		if environment["FUGUE_EDGE_CONTROL_AUTHORITY_RUNTIME_ENABLED"] != "true" || environment["FUGUE_EDGE_CONTROL_AUTHORITY_GROUP_IDS"] != groupID ||
			environment["FUGUE_EDGE_CONTROL_AUTHORITY_STATE_DIR"] != "/var/lib/fugue-edge-control" ||
			environment["FUGUE_EDGE_CONTROL_INVENTORY_WRITER_KEYRING_DIR"] != "/var/run/secrets/fugue-edge-control/inventory-writer" {
			t.Fatalf("%s authority environment drift: %+v", groupID, environment)
		}
		stateBound := false
		writerBound := false
		for _, volume := range deployment.Template.Spec.Volumes {
			if volume.Name == "authority-state" && volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == "edge-control-"+country+"-state" {
				stateBound = true
			}
			if volume.Name == "inventory-writer-keyring" && volume.Secret != nil &&
				volume.Secret.SecretName == "fugue-edge-control-inventory-writer-"+country && volume.Secret.DefaultMode == 384 {
				writerBound = true
			}
		}
		if !stateBound || !writerBound {
			t.Fatalf("%s authority state/identity projection is not group-local", groupID)
		}
	}
	for identity, found := range expectedNames {
		if !found {
			t.Fatalf("%s resource set is missing %s", groupID, identity)
		}
	}
}
