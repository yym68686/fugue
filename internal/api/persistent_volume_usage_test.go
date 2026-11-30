package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestLocalPathPersistentVolumeUsesDirectoryUsageWithoutCapacity(t *testing.T) {
	t.Parallel()

	const (
		directoryBytes = int64(26_900_922_368)
	)
	claimKey := clusterNamespacedResourceKey("tenant", "demo-data")
	nodeUsedBytes := uint64(229_870_346_240)
	nodeCapacity := uint64(439_634_501_632)
	app := model.App{ID: "app-demo", Name: "demo"}
	snapshot := resourceUsageSnapshot(
		"node-a",
		"tenant",
		"demo-pod",
		map[string]string{runtime.FugueLabelAppID: app.ID},
		kubeNodeSummaryVolume{
			Name: "data",
			PVCRef: &kubeNodeSummaryVolumeRef{
				Name:      "demo-data",
				Namespace: "tenant",
			},
			UsedBytes:     &nodeUsedBytes,
			CapacityBytes: &nodeCapacity,
		},
	)
	policies := fixtureVolumePolicies{
		strict: true,
		byClaim: map[string]fixtureVolumePolicy{
			claimKey: {usedBytes: int64Pointer(directoryBytes)},
		},
	}

	overlay := buildCurrentResourceUsageOverlayWithPolicies([]clusterNodeSnapshot{snapshot}, []model.App{app}, nil, policies)
	usage, ok := overlay.apps[app.ID]
	if !ok {
		t.Fatal("expected app resource usage")
	}
	if usage.PersistentStorageUsedBytes == nil || *usage.PersistentStorageUsedBytes != directoryBytes {
		t.Fatalf("expected directory usage %d, got %#v", directoryBytes, usage.PersistentStorageUsedBytes)
	}
	if usage.PersistentStorageCapacityBytes != nil {
		t.Fatalf("expected unenforced local-path capacity to be omitted, got %d", *usage.PersistentStorageCapacityBytes)
	}
}

func TestStrictPersistentVolumePoliciesSuppressUnclassifiedKubeletValues(t *testing.T) {
	t.Parallel()

	app := model.App{ID: "app-demo", Name: "demo"}
	nodeUsedBytes := uint64(229_870_346_240)
	nodeCapacity := uint64(439_634_501_632)
	snapshot := resourceUsageSnapshot(
		"node-a",
		"tenant",
		"demo-pod",
		map[string]string{runtime.FugueLabelAppID: app.ID},
		kubeNodeSummaryVolume{
			PVCRef:        &kubeNodeSummaryVolumeRef{Name: "unknown", Namespace: "tenant"},
			UsedBytes:     &nodeUsedBytes,
			CapacityBytes: &nodeCapacity,
		},
	)

	overlay := buildCurrentResourceUsageOverlayWithPolicies(
		[]clusterNodeSnapshot{snapshot},
		[]model.App{app},
		nil,
		fixtureVolumePolicies{strict: true, byClaim: map[string]fixtureVolumePolicy{}},
	)
	usage := overlay.apps[app.ID]
	if usage.PersistentStorageUsedBytes != nil || usage.PersistentStorageCapacityBytes != nil {
		t.Fatalf("expected unclassified persistent values to be omitted, got %#v", usage)
	}
}

func TestDedicatedPersistentVolumeKeepsKubeletUsageAndCapacity(t *testing.T) {
	t.Parallel()

	app := model.App{ID: "app-demo", Name: "demo"}
	usedBytes := uint64(3 * 1024 * 1024 * 1024)
	availableBytes := uint64(16 * 1024 * 1024 * 1024)
	capacityBytes := uint64(20 * 1024 * 1024 * 1024)
	snapshot := resourceUsageSnapshot(
		"node-a",
		"tenant",
		"demo-pod",
		map[string]string{runtime.FugueLabelAppID: app.ID},
		kubeNodeSummaryVolume{
			PVCRef:         &kubeNodeSummaryVolumeRef{Name: "demo-data", Namespace: "tenant"},
			UsedBytes:      &usedBytes,
			AvailableBytes: &availableBytes,
			CapacityBytes:  &capacityBytes,
		},
	)
	policies := fixtureVolumePolicies{
		strict: true,
		byClaim: map[string]fixtureVolumePolicy{
			clusterNamespacedResourceKey("tenant", "demo-data"): {useKubelet: true},
		},
	}

	overlay := buildCurrentResourceUsageOverlayWithPolicies([]clusterNodeSnapshot{snapshot}, []model.App{app}, nil, policies)
	usage := overlay.apps[app.ID]
	if usage.PersistentStorageUsedBytes == nil || *usage.PersistentStorageUsedBytes != int64(usedBytes) {
		t.Fatalf("expected kubelet usage %d, got %#v", usedBytes, usage.PersistentStorageUsedBytes)
	}
	if usage.PersistentStorageCapacityBytes == nil || *usage.PersistentStorageCapacityBytes != int64(capacityBytes) {
		t.Fatalf("expected kubelet capacity %d, got %#v", capacityBytes, usage.PersistentStorageCapacityBytes)
	}
	volumes := overlay.appPersistentVolumes[app.ID]
	if len(volumes) != 1 ||
		volumes[0].ClaimKey != "tenant/demo-data" ||
		volumes[0].AvailableBytes == nil ||
		*volumes[0].AvailableBytes != int64(availableBytes) {
		t.Fatalf("expected per-PVC kubelet available bytes %d, got %+v", availableBytes, volumes)
	}
}

func TestPersistentVolumeIsCountedOnceAcrossWorkloads(t *testing.T) {
	t.Parallel()

	app := model.App{ID: "app-demo", Name: "demo"}
	service := model.BackingService{ID: "service-postgres", Name: "postgres"}
	usedBytes := uint64(7 * 1024 * 1024 * 1024)
	capacityBytes := uint64(20 * 1024 * 1024 * 1024)
	volume := kubeNodeSummaryVolume{
		PVCRef:        &kubeNodeSummaryVolumeRef{Name: "shared-data", Namespace: "tenant"},
		UsedBytes:     &usedBytes,
		CapacityBytes: &capacityBytes,
	}
	snapshots := []clusterNodeSnapshot{
		resourceUsageSnapshot("node-a", "tenant", "app-pod", map[string]string{runtime.FugueLabelAppID: app.ID}, volume),
		resourceUsageSnapshot("node-b", "tenant", "postgres-pod", map[string]string{runtime.FugueLabelBackingServiceID: service.ID}, volume),
	}
	policies := fixtureVolumePolicies{
		strict: true,
		byClaim: map[string]fixtureVolumePolicy{
			clusterNamespacedResourceKey("tenant", "shared-data"): {useKubelet: true},
		},
	}

	overlay := buildCurrentResourceUsageOverlayWithPolicies(snapshots, []model.App{app}, []model.BackingService{service}, policies)
	appUsage := overlay.apps[app.ID]
	serviceUsage := overlay.services[service.ID]
	if appUsage.PersistentStorageUsedBytes != nil {
		t.Fatalf("expected shared claim to be attributed only once, app got %#v", appUsage.PersistentStorageUsedBytes)
	}
	if serviceUsage.PersistentStorageUsedBytes == nil || *serviceUsage.PersistentStorageUsedBytes != int64(usedBytes) {
		t.Fatalf("expected backing service to own shared claim usage, got %#v", serviceUsage.PersistentStorageUsedBytes)
	}
}

func TestPersistentVolumeObservationUsesConservativeDuplicatePodCapacity(t *testing.T) {
	t.Parallel()

	service := model.BackingService{ID: "service-postgres", Name: "postgres"}
	oldUsed := uint64(20 << 30)
	oldAvailable := uint64(6 << 30)
	oldCapacity := uint64(28 << 30)
	newUsed := uint64(20 << 30)
	newAvailable := uint64(18 << 30)
	newCapacity := uint64(40 << 30)
	snapshots := []clusterNodeSnapshot{
		resourceUsageSnapshot(
			"node-a",
			"tenant",
			"postgres-old",
			map[string]string{runtime.FugueLabelBackingServiceID: service.ID},
			kubeNodeSummaryVolume{
				PVCRef:         &kubeNodeSummaryVolumeRef{Name: "postgres-data", Namespace: "tenant"},
				UsedBytes:      &oldUsed,
				AvailableBytes: &oldAvailable,
				CapacityBytes:  &oldCapacity,
			},
		),
		resourceUsageSnapshot(
			"node-b",
			"tenant",
			"postgres-new",
			map[string]string{runtime.FugueLabelBackingServiceID: service.ID},
			kubeNodeSummaryVolume{
				PVCRef:         &kubeNodeSummaryVolumeRef{Name: "postgres-data", Namespace: "tenant"},
				UsedBytes:      &newUsed,
				AvailableBytes: &newAvailable,
				CapacityBytes:  &newCapacity,
			},
		),
	}
	policies := fixtureVolumePolicies{
		strict: true,
		byClaim: map[string]fixtureVolumePolicy{
			clusterNamespacedResourceKey("tenant", "postgres-data"): {useKubelet: true},
		},
	}

	overlay := buildCurrentResourceUsageOverlayWithPolicies(snapshots, nil, []model.BackingService{service}, policies)
	volumes := overlay.servicePersistentVolumes[service.ID]
	if len(volumes) != 1 ||
		volumes[0].CapacityBytes == nil ||
		*volumes[0].CapacityBytes != int64(oldCapacity) ||
		volumes[0].AvailableBytes == nil ||
		*volumes[0].AvailableBytes != int64(oldAvailable) {
		t.Fatalf("duplicate pod observations must retain the minimum capacity and available bytes: %+v", volumes)
	}
}

type fixtureVolumePolicy struct {
	useKubelet bool
	usedBytes  *int64
}

type fixtureVolumePolicies struct {
	strict  bool
	byClaim map[string]fixtureVolumePolicy
}

func (p fixtureVolumePolicies) ForClaim(key string) (bool, *int64) {
	if key == "" {
		return false, nil
	}
	value, ok := p.byClaim[key]
	if !ok {
		return !p.strict, nil
	}
	return value.useKubelet, cloneInt64Pointer(value.usedBytes)
}

func TestPersistentVolumeProbeUsesReadyNodeJanitor(t *testing.T) {
	t.Parallel()

	kubeServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v1/pods" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"metadata": map[string]any{"name": "node-janitor-a", "namespace": "fugue-system"},
					"spec":     map[string]any{"nodeName": "node-a"},
					"status": map[string]any{
						"phase": "Running",
						"containerStatuses": []map[string]any{
							{
								"name":  clusterNodeJanitorContainer,
								"state": map[string]any{"running": map[string]any{}},
							},
						},
					},
				},
			},
		})
	}))
	defer kubeServer.Close()

	client := &clusterNodeClient{
		client:      kubeServer.Client(),
		baseURL:     kubeServer.URL,
		bearerToken: "test-token",
	}
	runner := &fakeFilesystemExecRunner{outputs: [][]byte{[]byte("0\t26900922368\n")}}
	server := &Server{filesystemExecRunner: runner}
	source := persistentVolumeUsageSource{server: server, client: client}
	const script = "chroot /host /bin/sh -lc example"
	usage, err := source.RunDirectoryProbe(context.Background(), "node-a", script)
	if err != nil {
		t.Fatalf("measure persistent volume directory: %v", err)
	}
	if string(usage) != "0\t26900922368\n" {
		t.Fatalf("unexpected probe result: %q", usage)
	}
	if len(runner.calls) != 1 {
		t.Fatalf("expected one node-janitor exec, got %d", len(runner.calls))
	}
	call := runner.calls[0]
	if call.namespace != "fugue-system" || call.podName != "node-janitor-a" || call.container != clusterNodeJanitorContainer {
		t.Fatalf("unexpected node-janitor exec target: %#v", call)
	}
	if len(call.command) != 3 || call.command[0] != "/bin/bash" || call.command[1] != "-lc" || call.command[2] != script {
		t.Fatalf("unexpected node-janitor command: %#v", call.command)
	}
}

func resourceUsageSnapshot(
	nodeName string,
	namespace string,
	podName string,
	labels map[string]string,
	volume kubeNodeSummaryVolume,
) clusterNodeSnapshot {
	pod := clusterNodePod{}
	pod.Metadata.Name = podName
	pod.Metadata.Namespace = namespace
	pod.Metadata.Labels = labels
	pod.Spec.NodeName = nodeName
	summary := &kubeNodeSummary{
		Pods: []kubeNodeSummaryPod{
			{
				PodRef:  kubeNodeSummaryPodRef{Name: podName, Namespace: namespace},
				Volumes: []kubeNodeSummaryVolume{volume},
			},
		},
	}
	return clusterNodeSnapshot{
		node:    model.ClusterNode{Name: nodeName},
		pods:    []clusterNodePod{pod},
		summary: summary,
	}
}
