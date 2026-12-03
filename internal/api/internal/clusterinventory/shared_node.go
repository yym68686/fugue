package clusterinventory

import (
	"slices"
	"sort"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

const (
	SharedNodeName   = "internal-cluster"
	SharedNodeRegion = "Multiple countries"
	SharedRuntimeID  = model.DefaultManagedRuntimeID
)

type SharedNode struct {
	Status      string
	Region      string
	CreatedAt   *time.Time
	CountryCode string
	Workloads   []model.ClusterNodeWorkload
}

// Tenant responses collapse the shared pool into one synthetic node so the
// control plane does not leak internal server count or per-node locations.
func TenantSharedNode(snapshots []SharedNode, runtimeObj model.Runtime, defaultDisplayRegion string) (model.ClusterNode, bool) {
	if len(snapshots) == 0 {
		return model.ClusterNode{}, false
	}

	mergedWorkloads := make([]model.ClusterNodeWorkload, 0)
	workloadIndexes := make(map[string]int)
	status := "unknown"
	bestStatusRank := -1
	var createdAt *time.Time

	for _, snapshot := range snapshots {
		rank := StatusRank(snapshot.Status)
		if rank > bestStatusRank {
			bestStatusRank = rank
			status = snapshot.Status
		}

		if snapshot.CreatedAt != nil {
			if createdAt == nil || snapshot.CreatedAt.Before(*createdAt) {
				next := *snapshot.CreatedAt
				createdAt = &next
			}
		}

		for _, workload := range snapshot.Workloads {
			key := workload.Kind + "\x00" + workload.ID
			if index, ok := workloadIndexes[key]; ok {
				merged := &mergedWorkloads[index]
				merged.PodCount += workload.PodCount
				merged.Pods = append(merged.Pods, workload.Pods...)
				merged.RequestedCPUMilliCores = sumKnown(merged.RequestedCPUMilliCores, workload.RequestedCPUMilliCores)
				merged.UsedCPUMilliCores = sumKnown(merged.UsedCPUMilliCores, workload.UsedCPUMilliCores)
				merged.RequestedMemoryBytes = sumKnown(merged.RequestedMemoryBytes, workload.RequestedMemoryBytes)
				merged.UsedMemoryBytes = sumKnown(merged.UsedMemoryBytes, workload.UsedMemoryBytes)
				continue
			}

			workloadIndexes[key] = len(mergedWorkloads)
			workload.Pods = slices.Clone(workload.Pods)
			mergedWorkloads = append(mergedWorkloads, workload)
		}
	}

	sort.Slice(mergedWorkloads, func(i, j int) bool {
		if mergedWorkloads[i].Kind != mergedWorkloads[j].Kind {
			return mergedWorkloads[i].Kind < mergedWorkloads[j].Kind
		}
		if mergedWorkloads[i].Name != mergedWorkloads[j].Name {
			return mergedWorkloads[i].Name < mergedWorkloads[j].Name
		}
		return mergedWorkloads[i].ID < mergedWorkloads[j].ID
	})
	for index := range mergedWorkloads {
		sort.Slice(mergedWorkloads[index].Pods, func(i, j int) bool {
			return mergedWorkloads[index].Pods[i].Name < mergedWorkloads[index].Pods[j].Name
		})
	}
	displayRegion := strings.TrimSpace(defaultDisplayRegion)
	if region, ok := uniqueSharedWorkloadDisplayRegion(snapshots); ok {
		displayRegion = region
	} else if sharedLocationCount(snapshots) > 1 {
		displayRegion = SharedNodeRegion
	} else if runtimeRegion := managedSharedRuntimeDisplayRegion(runtimeObj, snapshots); runtimeRegion != "" {
		displayRegion = runtimeRegion
	}
	if displayRegion == "" {
		displayRegion = SharedNodeRegion
	}

	return model.ClusterNode{
		Name:      SharedNodeName,
		Status:    status,
		Region:    displayRegion,
		RuntimeID: SharedRuntimeID,
		Workloads: mergedWorkloads,
		CreatedAt: createdAt,
	}, true
}

func sumKnown(a, b *int64) *int64 {
	if a == nil || b == nil {
		return nil
	}
	sum := *a + *b
	return &sum
}

func hasLocation(snapshot SharedNode) bool {
	return snapshot.CountryCode != "" || strings.TrimSpace(snapshot.Region) != ""
}

func uniqueSharedWorkloadDisplayRegion(snapshots []SharedNode) (string, bool) {
	found := false
	var locationKey string
	var region string

	for _, snapshot := range snapshots {
		if len(snapshot.Workloads) == 0 || !hasLocation(snapshot) {
			continue
		}

		nextKey := sharedLocationKey(snapshot)
		nextRegion := strings.TrimSpace(snapshot.Region)
		if !found {
			found = true
			locationKey = nextKey
			region = nextRegion
			continue
		}
		if locationKey != nextKey {
			return "", false
		}
	}

	if !found {
		return "", false
	}
	return region, true
}

func managedSharedRuntimeDisplayRegion(runtimeObj model.Runtime, snapshots []SharedNode) string {
	if runtimeObj.ID == "" {
		return ""
	}
	if countryCode := strings.TrimSpace(runtimeObj.Labels[runtime.LocationCountryCodeLabelKey]); countryCode != "" {
		countryCode = strings.ToLower(countryCode)
		for _, snapshot := range snapshots {
			if snapshot.CountryCode == countryCode && strings.TrimSpace(snapshot.Region) != "" {
				return strings.TrimSpace(snapshot.Region)
			}
		}
		return countryCode
	}
	if region := strings.TrimSpace(runtimeObj.Labels[runtime.RegionLabelKey]); region != "" {
		return region
	}
	return ""
}

func sharedLocationKey(snapshot SharedNode) string {
	if snapshot.CountryCode != "" {
		return "country:" + snapshot.CountryCode
	}
	return "region:" + strings.ToLower(strings.TrimSpace(snapshot.Region))
}

func sharedLocationCount(snapshots []SharedNode) int {
	if len(snapshots) == 0 {
		return 0
	}

	keys := map[string]struct{}{}
	for _, snapshot := range snapshots {
		if !hasLocation(snapshot) {
			continue
		}
		keys[sharedLocationKey(snapshot)] = struct{}{}
	}
	return len(keys)
}

func StatusRank(status string) int {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "ready":
		return 3
	case "not-ready":
		return 2
	case "unknown":
		return 1
	default:
		return 0
	}
}
