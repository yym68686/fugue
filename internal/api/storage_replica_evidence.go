package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"

	sc "fugue/internal/storagecapacity"
	storagekube "fugue/internal/storagecapacity/kube"
	storagev1 "k8s.io/api/storage/v1"
)

type longhornClass struct {
	Name     string `json:"name"`
	Engine   string `json:"data_engine,omitempty"`
	Replicas int    `json:"replicas,omitempty"`
	Reclaim  string `json:"reclaim_policy,omitempty"`
	Binding  string `json:"binding_mode,omitempty"`
}

type longhornVolume struct {
	Name       string `json:"name"`
	Engine     string `json:"data_engine,omitempty"`
	Access     string `json:"access_mode,omitempty"`
	Replicas   int    `json:"replicas,omitempty"`
	Node       string `json:"node_name,omitempty"`
	State      string `json:"state,omitempty"`
	Robustness string `json:"robustness,omitempty"`
	Actual     *int64 `json:"actual_bytes,omitempty"`
	Logical    *int64 `json:"logical_bytes,omitempty"`
	Snapshots  *int   `json:"snapshots,omitempty"`
}

func replicaBytes(raw json.RawMessage) *int64 {
	n, err := strconv.ParseInt(strings.Trim(string(raw), "\""), 10, 64)
	if err != nil || n < 0 {
		return nil
	}
	return &n
}

// Never export StorageClass parameters, volume secrets, paths, or snapshot
// names. A replica count is a policy, not proof of a retained filesystem.
func (o *storageReadiness) inspectLonghornVolumes(ctx context.Context, c *clusterNodeClient) {
	var classes storagev1.StorageClassList
	if c.doJSON(ctx, http.MethodGet, "/apis/storage.k8s.io/v1/storageclasses", &classes) == nil && classes.Items != nil && classes.Continue == "" {
		out := []longhornClass{}
		verified := false
		for _, v := range classes.Items {
			if v.Name == sc.NodeElasticClass {
				if o.Policy.Current.RootNodeUID != "" {
					verified = storagekube.ValidateRootClass(v, o.Node) == nil
				} else {
					verified = storagekube.ValidateClass(v, sc.Binding{Placement: sc.Placement{Class: sc.NodeElasticClass}}) == nil
				}
			}
			if v.Provisioner != "driver.longhorn.io" {
				continue
			}
			item := longhornClass{Name: v.Name, Engine: v.Parameters["dataEngine"]}
			if n, err := strconv.Atoi(v.Parameters["numberOfReplicas"]); err == nil && n > 0 {
				item.Replicas = n
			}
			if v.ReclaimPolicy != nil {
				item.Reclaim = string(*v.ReclaimPolicy)
			}
			if v.VolumeBindingMode != nil {
				item.Binding = string(*v.VolumeBindingMode)
			}
			out = append(out, item)
		}
		o.Classes = &out
		o.QuotaClass = &verified
	}
	var volumes struct {
		Metadata struct{ Continue string }
		Items    []struct {
			Metadata struct{ Name string }
			Spec     struct {
				DataEngine, AccessMode string
				NumberOfReplicas       int
				Size                   json.RawMessage
			}
			Status struct {
				ActualSize                       json.RawMessage
				CurrentNodeID, State, Robustness string
			}
		}
	}
	if c.doJSON(ctx, http.MethodGet, replicaRoot+"volumes", &volumes) != nil || volumes.Items == nil || volumes.Metadata.Continue != "" {
		return
	}
	var snapshots struct {
		Metadata struct{ Continue string }
		Items    []struct{ Spec struct{ Volume string } }
	}
	known := c.doJSON(ctx, http.MethodGet, replicaRoot+"snapshots", &snapshots) == nil && snapshots.Items != nil && snapshots.Metadata.Continue == ""
	counts := map[string]int{}
	for _, v := range snapshots.Items {
		if v.Spec.Volume == "" {
			known = false
			break
		}
		counts[v.Spec.Volume]++
	}
	result := make([]longhornVolume, 0, len(volumes.Items))
	for _, v := range volumes.Items {
		item := longhornVolume{Name: v.Metadata.Name, Engine: v.Spec.DataEngine, Replicas: v.Spec.NumberOfReplicas, Node: v.Status.CurrentNodeID, Access: v.Spec.AccessMode,
			State: v.Status.State, Robustness: v.Status.Robustness, Actual: replicaBytes(v.Status.ActualSize), Logical: replicaBytes(v.Spec.Size)}
		if known {
			count := counts[item.Name]
			item.Snapshots = &count
		}
		result = append(result, item)
	}
	o.Volumes = &result
}
