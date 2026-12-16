package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	"strings"
	"testing"
)

func TestOperationPersistsExactStoragePlacementMemoryDecision(t *testing.T) {
	svc, app, op := recoveryFixture(t)
	f := newStoragePlacementFixture(t)
	svc.newKubeClient = func(string) (*kubeClient, error) { return f.client, nil }
	app.Spec.Replicas = 1
	app.Spec.Resources = &model.ResourceSpec{MemoryMebibytes: 1600, MemoryLimitMebibytes: 3200}
	app.Spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeDedicatedPVC, StorageClassName: f.class.Name, StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	op.DesiredSpec = &app.Spec
	claims, err := appStorageClaimRequests(svc.Renderer.BuildManagedAppChildObjects(app, runtimepkg.SchedulingConstraints{}, nil))
	testkit.Requiref(t, !(err != nil || len(claims) != 1), "render claims: %v %v", claims, err)
	f.pvc.Name, f.pvc.Namespace = claims[0].Name, runtimepkg.NamespaceForTenant(app.TenantID)
	f.pv.Spec.ClaimRef.Name, f.pv.Spec.ClaimRef.Namespace = f.pvc.Name, f.pvc.Namespace
	f.pv.Spec.CSI = nil
	f.pv.Spec.HostPath = &corev1.HostPathVolumeSource{Path: "/private/storage-path-must-not-be-recorded"}
	f.pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: kubeHostnameLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{"storage-ready"}}}}}}}
	f.class.Provisioner = "example.test/local"
	var other kubePod
	other.Metadata.Name = "foreign-workload-must-not-be-recorded"
	other.Spec.NodeName = "storage-ready"
	other.Spec.Containers = []kubeContainerSpec{{Resources: kubeResourceRequirements{Requests: map[string]string{"memory": "32Gi"}}}}
	other.Status.Phase = "Running"
	f.pods = []kubePod{other}
	ctx := context.WithValue(context.Background(), schedulingOperationKey{}, op.ID)
	_, err = svc.managedSchedulingConstraintsForApp(ctx, app)
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "memory_request_budget_exceeded") || !strings.Contains(err.Error(), "ratio=0.9")), "expected precise memory rejection, got %v", err)
	testkit.Requiref(t, !(strings.Contains(err.Error(), "storage-ready") || strings.Contains(err.Error(), "compute-only")), "error leaked physical identity: %v", err)
	items, err := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Requiref(t, !(err != nil || len(items) != 1), "missing durable decision: %v %v", items, err)
	b, _ := json.Marshal(items[0].Payload)
	var payload struct {
		Decision model.SchedulingDecision `json:"scheduling_decision"`
	}
	mustNoErr(t, json.Unmarshal(b, &payload))
	d := payload.Decision
	testkit.Requiref(t, !(d.Outcome != "rejected" || d.MemoryRequestRatio != .9 || d.CPUCapacityEnforced || d.Demand.MemoryBytes != 1600*1024*1024 || len(d.Nodes) != 2 || !d.Volumes[0].NodeAffinityRequired), "wrong snapshot: %+v", d)
	n := d.Nodes[1]
	testkit.Requiref(t, !(n.Requested.MemoryBytes != 32*1024*1024*1024 || n.Budget.MemoryBytes != resourceCapacityWithRatio(n.Allocatable.MemoryBytes, .9) || n.Volumes[0].AffinityMatches == nil || !*n.Volumes[0].AffinityMatches), "wrong actual capacity/affinity: %+v", n)
	testkit.Requiref(t, !(strings.Contains(string(b), other.Metadata.Name) || strings.Contains(string(b), "private/storage-path")), "recorded forbidden workload/storage fields: %s", b)
	testkit.Requiref(t, !(!strings.Contains(string(b), "storage-ready") || !strings.Contains(string(b), "node_affinity")), "missing administrator identity/affinity evidence: %s", b)
}

func TestSchedulingNodeRecordsAllGatesWithoutAddingCPUGate(t *testing.T) {
	app := model.App{Spec: model.AppSpec{Replicas: 1, Resources: &model.ResourceSpec{CPUMilliCores: 9000, MemoryMebibytes: 1024}}}
	o := newSchedulingObservation(app, "app_placement")
	o.resourceInventoryObserved = true
	node := storageFixtureNode("private-node")
	node.Spec.Unschedulable = true
	node.Status.Conditions = []kubeNodeCondition{{Type: "Ready", Status: "False"}, {Type: "DiskPressure", Status: "True"}}
	node.Spec.Taints = []kubeTaint{{Key: "private-taint", Effect: "NoSchedule"}}
	n := o.observeNode(node.Metadata.Name, node, true, managedSharedNodeRequests{memoryBytes: 32 << 30, ephemeralBytes: 201 << 30}, managedSharedNodeRequests{}, map[string]string{"other-runtime": "required"}, nil, nil, nil)
	zero := int64(0)
	n.AvailablePodAddresses = &zero
	o.capacity(n)
	got := map[string]bool{}
	for _, r := range n.Rejections {
		got[r.Code] = true
	}
	for _, code := range []string{"runtime_selector_mismatch", "node_not_ready", "node_unschedulable", "node_disk_pressure", "node_taint_not_tolerated", "pod_addresses_insufficient", "memory_request_budget_exceeded", "ephemeral_storage_insufficient"} {
		testkit.Checkf(t, got[code], "missing %s: %+v", code, n.Rejections)
	}
	testkit.Requiref(t, len(got) == 8, "unexpected admission gate: %+v", got)
}

func TestSchedulingEvidenceChunksAndDoesNotExposeUnrelatedRuntimeCapacity(t *testing.T) {
	svc, app, op := recoveryFixture(t)
	o := newSchedulingObservation(app, "app_placement")
	o.resourceInventoryObserved = true
	o.decision.Outcome = "rejected"
	for i := 0; i < 49; i++ {
		node := storageFixtureNode(fmt.Sprintf("private-node-%03d", i))
		o.observeNode(node.Metadata.Name, node, true, managedSharedNodeRequests{memoryBytes: 1234567}, managedSharedNodeRequests{}, map[string]string{"unrelated-runtime": "required"}, nil, nil, nil)
	}
	ctx := context.WithValue(context.Background(), schedulingOperationKey{}, op.ID)
	svc.recordSchedulingObservation(ctx, app, o, nil)
	items, err := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Requiref(t, !(err != nil || len(items) != 3), "missing chunks: count=%d err=%v", len(items), err)
	count := 0
	for _, e := range items {
		b, _ := json.Marshal(e.Payload)
		testkit.Requiref(t, !(len(b) >= 128*1024 || e.Payload["payload_truncated"] != nil), "snapshot was truncated: %s", b)
		var p struct {
			Decision model.SchedulingDecision `json:"scheduling_decision"`
		}
		_ = json.Unmarshal(b, &p)
		count += len(p.Decision.Nodes)
		for _, n := range p.Decision.Nodes {
			testkit.Requiref(t, !(n.Requested.MemoryBytes != 0 || n.ResourceInventoryObserved), "unrelated runtime capacity exposed: %+v", n)
		}
		testkit.Require(t, strings.Contains(string(b), "1234567"), "administrator snapshot lost actual resource values")
	}
	testkit.Requiref(t, count == 49, "lost node decisions: %d", count)
}

func TestSchedulingStopHasNoObservationDependencyAndIdleDoesNotInventOperation(t *testing.T) {
	svc, app, op := recoveryFixture(t)
	f := newStoragePlacementFixture(t)
	svc.newKubeClient = func(string) (*kubeClient, error) {
		t.Fatal("stop tried to initialize Kubernetes observations")
		return nil, nil
	}
	app.Spec.Replicas = 0
	app.Spec.PersistentStorage = &model.AppPersistentStorageSpec{StorageClassName: f.class.Name}
	ctx := context.WithValue(context.Background(), schedulingOperationKey{}, op.ID)
	testkit.NoErr(t, testkit.Err(svc.managedSchedulingConstraintsForApp(ctx, app)))
	items, _ := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Requiref(t, len(items) == 1, "stop evidence count: %d", len(items))
	o := newSchedulingObservation(app, "app_placement")
	svc.recordSchedulingObservation(context.Background(), app, o, nil)
	after, _ := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Require(t, len(after) == 1, "idle reconcile invented operation evidence")
}

func TestSchedulingObservationFailurePreservesCauseAndDoesNotClaimRejection(t *testing.T) {
	svc, app, op := recoveryFixture(t)
	app.Spec.Replicas = 1
	app.Spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeDedicatedPVC, StorageClassName: "network-storage", StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	svc.newKubeClient = func(string) (*kubeClient, error) { return nil, context.Canceled }
	ctx := context.WithValue(context.Background(), schedulingOperationKey{}, op.ID)
	_, err := svc.managedSchedulingConstraintsForApp(ctx, app)
	testkit.Requiref(t, !(!errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "scheduling observation failed")), "observation lost cancellation/error identity: %v", err)
	items, err := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Requiref(t, !(err != nil || len(items) != 1 || items[0].Confidence != model.OperationEvidenceConfidenceInsufficientEvidence || items[0].Severity != model.OperationEvidenceSeverityWarning), "invented a capacity rejection from observation failure: %+v %v", items, err)
}

func TestSurgeDecisionUsesRenderedDemandWithoutSubtractingServingPod(t *testing.T) {
	svc, app, op := recoveryFixture(t)
	f := newStoragePlacementFixture(t)
	app.Spec.Replicas = 1
	app.Spec.Resources = &model.ResourceSpec{MemoryMebibytes: 512}
	app = svc.Renderer.PrepareApp(app)
	deployment, found := expectedManagedAppDeployment(app, runtimepkg.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: "storage-ready"}})
	testkit.Require(t, found, "no rendered deployment")
	var serving kubePod
	serving.Metadata.Name, serving.Spec.NodeName = runtimepkg.RuntimeAppResourceName(app)+"-ready", "storage-ready"
	serving.Spec.Containers = []kubeContainerSpec{{Resources: kubeResourceRequirements{Requests: map[string]string{"memory": "32Gi"}}}}
	serving.Status.Phase = "Running"
	f.pods = []kubePod{serving}
	ctx := context.WithValue(context.Background(), schedulingOperationKey{}, op.ID)
	err := svc.observeZeroDowntimeCapacity(ctx, app, f.client, deployment)
	var cause *operationexecution.SchedulingError
	if !errors.As(err, &cause) || cause.Failure.Outcome != "rejected" || cause.OperationID != op.ID {
		t.Fatalf("unbound surge rejection %v", err)
	}
	items, _ := svc.Store.ListOperationEvidence(model.OperationEvidenceFilter{PlatformAdmin: true, OperationID: op.ID, Types: []string{model.OperationEvidenceTypeSchedulingDecision}})
	testkit.Requiref(t, len(items) == 1, "missing surge evidence: %+v", items)
	if items[0].Payload["scheduling_decision_id"] != cause.Failure.DecisionID {
		t.Fatal("surge failure did not reference the persisted observation")
	}
	b, _ := json.Marshal(items[0].Payload)
	var p struct {
		Decision model.SchedulingDecision `json:"scheduling_decision"`
	}
	_ = json.Unmarshal(b, &p)
	d := p.Decision
	testkit.Requiref(t, !(d.Stage != "surge_capacity" || d.MemoryRequestRatio != 1 || d.Demand.MemoryBytes != deploymentTemplateRequests(deployment).memoryBytes || d.RequiredPodAddresses != 1 || d.Nodes[1].EffectiveRequested.MemoryBytes != 32<<30 || d.Nodes[1].ExistingApp.MemoryBytes != 0), "surge policy/demand drifted: %+v", d)
}
