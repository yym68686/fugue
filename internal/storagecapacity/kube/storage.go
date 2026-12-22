// Package kube checks the Kubernetes objects that implement a storage contract.
package kube

import (
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"sigs.k8s.io/yaml"
)

func CapacityPath(b sc.Binding) string {
	if b.Class() == sc.NodeElasticClass || b.Class() == sc.AccountClass {
		return sc.NodeRoot + "/"
	}
	return "/var/lib/fugue/pools/elastic/volumes/"
}

// ValidateRootClass binds the opt-in class to the same host as the policy
// and pre-binding consumer. Never change Kubernetes' own default class.
func ValidateRootClass(class storagev1.StorageClass, node string) error {
	if node == "" || len(class.AllowedTopologies) != 1 || len(class.AllowedTopologies[0].MatchLabelExpressions) != 1 ||
		class.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" ||
		class.Annotations["storageclass.beta.kubernetes.io/is-default-class"] == "true" {
		return sc.RevisionChanged()
	}
	term := class.AllowedTopologies[0].MatchLabelExpressions[0]
	if term.Key != corev1.LabelHostname || len(term.Values) != 1 || term.Values[0] != node {
		return sc.RevisionChanged()
	}
	return ValidateClass(class, sc.Binding{Placement: sc.Placement{Class: sc.NodeElasticClass}})
}

// ValidateClass is used before quoting and again before creating a claim.
func ValidateClass(class storagev1.StorageClass, b sc.Binding) error {
	name := b.Class()
	if class.Name != name || class.DeletionTimestamp != nil || class.ReclaimPolicy == nil || *class.ReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		class.VolumeBindingMode == nil || *class.VolumeBindingMode != storagev1.VolumeBindingWaitForFirstConsumer {
		return sc.RevisionChanged()
	}
	if b.Reserved == 0 {
		var entries []struct {
			Name    string            `json:"name"`
			Value   string            `json:"value"`
			Enabled string            `json:"enabled"`
			Data    map[string]string `json:"data"`
		}
		if err := yaml.Unmarshal([]byte(class.Annotations["cas.openebs.io/config"]), &entries); err != nil {
			return err
		}
		valid := map[string]bool{}
		for _, entry := range entries {
			switch entry.Name {
			case "StorageType":
				valid[entry.Name] = entry.Value == "hostpath"
			case "BasePath":
				valid[entry.Name] = entry.Value+"/" == CapacityPath(b)
			case "EXT4Quota":
				valid[entry.Name] = entry.Enabled == "true" && entry.Data["hardLimitGrace"] == "0%" && entry.Data["softLimitGrace"] == "0%"
			}
		}
		if name == sc.NodeElasticClass || name == sc.AccountClass {
			if len(entries) != 2 || class.AllowVolumeExpansion != nil && *class.AllowVolumeExpansion {
				return sc.RevisionChanged()
			}
		} else if !valid["EXT4Quota"] {
			return sc.RevisionChanged()
		}
		if class.Provisioner != "openebs.io/local" || !valid["BasePath"] || !valid["StorageType"] {
			return sc.RevisionChanged()
		}
	} else if class.Provisioner != "local.csi.openebs.io" || class.Parameters["thinProvision"] != "no" || class.Parameters["storage"] != "lvm" || name == sc.NodeFullClass && (class.Parameters["volgroup"] != sc.NodeVG || class.AllowVolumeExpansion != nil && *class.AllowVolumeExpansion) {
		return sc.RevisionChanged()
	}
	return nil
}
