package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/runtime"
)

func TestReconcileManagedPostgresAutoCPUQueuesGuardedOperation(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	if err := st.Init(); err != nil {
		t.Fatal(err)
	}
	tenant, err := st.CreateTenant("Database CPU policy")
	if err != nil {
		t.Fatal(err)
	}
	project, err := st.CreateProject(tenant.ID, "database", "")
	if err != nil {
		t.Fatal(err)
	}
	app, err := st.CreateApp(tenant.ID, project.ID, "database-app", "", model.AppSpec{
		Image: "example/app:1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
		RightSizing: &model.AppRightSizingSpec{Mode: model.AppRightSizingModeDisabled},
		Postgres: &model.AppPostgresSpec{
			Database: "app", User: "app", Password: "test", StorageSize: "1Gi",
			Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512, MemoryLimitMebibytes: 768},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	service := app.BackingServices[0]
	namespace := runtime.NamespaceForTenant(tenant.ID)
	cluster, observation := managedPostgresResizeInvariantFixture(t)
	cluster.Metadata.Name = service.Spec.Postgres.ServiceName
	cluster.Metadata.Labels = map[string]string{runtime.FugueLabelBackingServiceID: service.ID}
	cluster.Status.SystemID = "123456"
	observation.Namespace = namespace
	observation.Labels[cloudNativePGClusterLabel] = cluster.Metadata.Name
	observation.OwnerReferences[0].Name = cluster.Metadata.Name
	observation.DesiredResources = kubeResourceRequirements{
		Requests: map[string]string{"cpu": "100m", "memory": "512Mi"},
		Limits:   map[string]string{"memory": "768Mi"},
	}
	now := time.Now().UTC()
	var samples []model.ResourceUsageSample
	cpu := int64(11)
	for i := 0; i < 12; i++ {
		samples = append(samples, model.ResourceUsageSample{TenantID: tenant.ID, ProjectID: project.ID, TargetKind: managedPostgresCPUUsageSampleKind, TargetID: service.ID, ObservedAt: now.Add(-time.Duration(i+1) * time.Minute), CPUMilliCores: &cpu})
	}
	if err := st.RecordResourceUsageSamples(samples, time.Time{}); err != nil {
		t.Fatal(err)
	}
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.Method != http.MethodGet {
			t.Errorf("automatic scheduler mutated Kubernetes: %s", r.Method)
			w.WriteHeader(405)
			return
		}
		switch r.URL.Path {
		case "/apis/postgresql.cnpg.io/v1/namespaces/" + namespace + "/clusters/" + cluster.Metadata.Name:
			_ = json.NewEncoder(w).Encode(cluster)
		case "/api/v1/namespaces/" + namespace + "/pods/" + observation.PodName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name": observation.PodName, "namespace": namespace, "uid": observation.PodUID, "resourceVersion": observation.ResourceVersion,
					"generation": observation.Generation, "labels": observation.Labels, "ownerReferences": observation.OwnerReferences,
				},
				"spec": map[string]any{
					"nodeName":   observation.NodeName,
					"containers": []kubeResizeContainerSpec{{Name: observation.ContainerName, Resources: observation.DesiredResources}},
				},
				"status": map[string]any{
					"phase": observation.Phase, "observedGeneration": observation.Generation,
					"conditions": []kubePodCondition{{Type: "Ready", Status: "True"}},
					"containerStatuses": []map[string]any{{
						"name": observation.ContainerName, "ready": true, "restartCount": observation.RestartCount,
						"state":     map[string]any{"running": map[string]string{"startedAt": observation.ContainerStartedAt}},
						"resources": observation.DesiredResources,
					}},
				},
			})
		default:
			t.Errorf("unexpected read %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL}
	s := &Service{Store: st, Config: config.ControllerConfig{KubectlApply: true, ManagedPostgresInPlaceResize: config.ManagedPostgresInPlaceResizeConfig{Enabled: true}}}
	s.managedPostgresResizePreflightProbe = func(context.Context, *kubeClient, string, model.AppPostgresSpec, managedPostgresResizeSnapshot) error {
		return nil
	}
	if queued, err := s.reconcileManagedPostgresAutoCPURequest(context.Background(), client, app); err != nil || queued || reads.Load() != 0 {
		t.Fatalf("disabled database policy processed: queued=%v reads=%d err=%v", queued, reads.Load(), err)
	}
	s.Config.ManagedPostgresInPlaceResize.AutoCPURequestResizeEnabled = true
	if queued, err := s.reconcileManagedPostgresAutoCPURequest(context.Background(), client, app); err != nil || !queued {
		t.Fatalf("automatic resize not queued: queued=%v err=%v", queued, err)
	}
	ops, err := st.ListOperationsByApp(tenant.ID, false, app.ID)
	if err != nil || len(ops) != 1 {
		t.Fatalf("operations=%d err=%v", len(ops), err)
	}
	op := ops[0]
	want := model.ResourceSpec{CPUMilliCores: 15, MemoryMebibytes: 512, MemoryLimitMebibytes: 768}
	actor := managedPostgresCPURequestActor(managedPostgresResizeSnapshot{Cluster: cluster, Observation: observation}, 100)
	if op.Type != model.OperationTypeDatabaseResize || op.RequestedByID != actor || op.ServiceID != service.ID || op.DesiredSpec.Postgres.RuntimeResources == nil || *op.DesiredSpec.Postgres.RuntimeResources != want {
		t.Fatalf("unexpected queued intent %+v", op)
	}
	stored, err := st.GetBackingService(service.ID)
	if err != nil || stored.Spec.Postgres.RuntimeResources != nil {
		t.Fatalf("unverified runtime target persisted: err=%v", err)
	}
	if reads.Load() != 6 {
		t.Fatalf("expected Cluster and Pod reads before, during and after the probe, got %d", reads.Load())
	}
}

func TestManagedPostgresAutoCPURecommendationPreservesLiveEnvelope(t *testing.T) {
	now := time.Now().UTC()
	current := model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 512, CPULimitMilliCores: 250, MemoryLimitMebibytes: 768}
	for _, test := range []struct {
		name  string
		cpu   int64
		age   time.Duration
		count int
		want  int64
	}{
		{"p75 rounded", 11, time.Minute, 12, 15},
		{"zero floor", 0, time.Minute, 12, 1},
		{"existing rounding", 1, time.Minute, 12, 5},
		{"upscale", 101, time.Minute, 12, 105},
		{"clamped to live limit", 256, time.Minute, 12, 250},
		{"below threshold", 99, time.Minute, 12, 0},
		{"stale", 4, time.Hour, 12, 0},
		{"insufficient", 4, time.Minute, 11, 0},
		{"future", 4, -time.Minute, 12, 0},
		{"negative", -1, time.Minute, 12, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			samples := make([]model.ResourceUsageSample, test.count)
			for i := range samples {
				samples[i] = model.ResourceUsageSample{CPUMilliCores: &test.cpu, ObservedAt: now.Add(-test.age)}
			}
			target := managedPostgresAutoCPURequestTarget(current, samples, now)
			if test.want == 0 {
				if target != nil {
					t.Fatalf("unexpected target %+v", target)
				}
				return
			}
			want := model.ResourceSpec{CPUMilliCores: test.want, MemoryMebibytes: 512, CPULimitMilliCores: 250, MemoryLimitMebibytes: 768}
			if target == nil || *target != want {
				t.Fatalf("target=%+v want=%+v", target, want)
			}
		})
	}
	// P75 must not turn a single CPU spike into a request or use P50.
	values := []int64{1, 1, 1, 1, 1, 1, 11, 11, 11, 11, 11, 900}
	samples := make([]model.ResourceUsageSample, len(values))
	for i := range values {
		samples[i] = model.ResourceUsageSample{CPUMilliCores: &values[i], ObservedAt: now.Add(-time.Minute)}
	}
	target := managedPostgresAutoCPURequestTarget(current, samples, now)
	if target == nil || target.CPUMilliCores != 15 {
		t.Fatalf("P75 target=%+v", target)
	}
}

func TestAutomaticPostgresCPURequiresExactDatabaseProcess(t *testing.T) {
	f := newManagedPostgresResizeExecutorFixture(t)
	f.snapshot.Cluster.Status.SystemID = "123456"
	f.snapshot.Cluster.Metadata.Labels = map[string]string{runtime.FugueLabelBackingServiceID: "service-db"}
	target := cloneKubeResourceRequirements(f.snapshot.Observation.DesiredResources)
	target.Requests["cpu"] = "150m"
	op := model.Operation{RequestedByID: managedPostgresCPURequestActor(f.snapshot, 100)}
	if err := validateManagedPostgresAutomaticCPUTarget(op, "service-db", f.snapshot, target); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*managedPostgresResizeSnapshot){
		func(s *managedPostgresResizeSnapshot) { s.Cluster.Metadata.UID = "replacement-cluster" },
		func(s *managedPostgresResizeSnapshot) { s.Cluster.Status.SystemID = "replacement-system" },
		func(s *managedPostgresResizeSnapshot) { s.Observation.PodUID = "replacement-pod" },
		func(s *managedPostgresResizeSnapshot) { s.Observation.RestartCount++ },
	} {
		drifted := cloneManagedPostgresResizeSnapshot(f.snapshot)
		mutate(&drifted)
		if err := validateManagedPostgresAutomaticCPUTarget(op, "service-db", drifted, target); err == nil {
			t.Fatal("different database process admitted")
		}
	}
}

func TestAutomaticPostgresCPUTargetRejectsNonCPUDrift(t *testing.T) {
	f := newManagedPostgresResizeExecutorFixture(t)
	f.snapshot.Cluster.Status.SystemID = "123456"
	f.snapshot.Cluster.Metadata.Labels = map[string]string{runtime.FugueLabelBackingServiceID: "service-db"}
	current := f.snapshot.Observation.DesiredResources
	delete(current.Limits, "cpu")
	target := cloneKubeResourceRequirements(current)
	target.Requests["cpu"] = "15m"
	op := model.Operation{RequestedByID: managedPostgresCPURequestActor(f.snapshot, 100)}
	if err := validateManagedPostgresAutomaticCPUTarget(op, "service-db", f.snapshot, target); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*kubeResourceRequirements){
		func(r *kubeResourceRequirements) { r.Requests["memory"] = "768Mi" },
		func(r *kubeResourceRequirements) { r.Limits["memory"] = "1Gi" },
		func(r *kubeResourceRequirements) { r.Limits["cpu"] = "500m" },
		func(r *kubeResourceRequirements) { r.Requests["cpu"] = "10m" },
	} {
		drifted := cloneManagedPostgresResizeSnapshot(f.snapshot)
		mutate(&drifted.Observation.DesiredResources)
		if err := validateManagedPostgresAutomaticCPUTarget(op, "service-db", drifted, target); err == nil {
			t.Fatal("live envelope drift accepted")
		}
	}
}

func TestExecuteManagedPostgresCPUDownscalePreservesPodAndLimits(t *testing.T) {
	f := newManagedPostgresResizeExecutorFixture(t)
	f.snapshot.Cluster.Status.SystemID = "123456"
	f.snapshot.Cluster.Metadata.Labels = map[string]string{runtime.FugueLabelBackingServiceID: "service-db"}
	op := model.Operation{RequestedByID: managedPostgresCPURequestActor(f.snapshot, 100)}
	f.snapshot.Observation.InitContainers = []kubeResizeContainerSpec{{Name: "bootstrap-controller", Resources: kubeResourceRequirements{Requests: map[string]string{"cpu": "1m", "memory": "256Mi"}}}}
	target := cloneKubeResourceRequirements(f.snapshot.Observation.DesiredResources)
	target.Requests["cpu"] = "15m"
	final, err := executeManagedPostgresResizeStages(context.Background(), target, config.ManagedPostgresInPlaceResizeConfig{Enabled: true, CPURequestDownscaleEnabled: true}, 5*time.Second, time.Millisecond, f.hooks())
	if err != nil {
		t.Fatal(err)
	}
	if f.patchCalls != 1 || final.Observation.PodUID != f.initialPodUID || final.Observation.RestartCount != f.initialRestartCount {
		t.Fatalf("unexpected mutation/restart %+v", final.Observation)
	}
	if err := validateManagedPostgresAutomaticCPUTarget(op, "service-db", final, target); err != nil {
		t.Fatal(err)
	}
}
