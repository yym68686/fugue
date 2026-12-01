package releaseguardian

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	kubetest "k8s.io/client-go/testing"
)

func TestLoadStableLKGIgnoresBrokenCandidateStateAndRejectsIdentityDrift(t *testing.T) {
	key := Key{Component: "edge-control-test", Group: "test"}
	now := time.Unix(100, 0).UTC()
	data, monitor, artifact, target := guardianStableFixture(t, key, now)
	recordName := monitorRecordNameFromDigest(key.Component, monitor.RecordDigest)
	immutable := true
	state := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "fugue-release-monitor-" + key.Component, Namespace: "fugue-system"},
		Data:       map[string]string{"recordName": recordName},
	}
	recordMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: recordName, Namespace: "fugue-system"},
		Immutable:  &immutable, Data: data,
	}
	client := fake.NewSimpleClientset(state, recordMap,
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: desiredName(key), Namespace: "fugue-system"}, Data: map[string]string{"desired.json": "broken candidate"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: statusName(key), Namespace: "fugue-system"}, Data: map[string]string{"status.json": "broken status"}},
	)
	store, err := NewKubeStore(client, []TargetConfig{{Key: key, Namespace: "fugue-system", MonitorComponent: key.Component, DependencyService: "service"}})
	if err != nil {
		t.Fatal(err)
	}
	candidate := guardianCandidateFixture(t, key, target, artifact.TopDigest, []byte(data["forward.json"]), now)
	plan, err := declarativerelease.DecodePlan(bytes.NewReader(candidate["release-plan.json"]))
	if err != nil {
		t.Fatal(err)
	}
	release := plan.Releases[0]
	failures := map[string]error{
		state.Name:     &url.Error{Op: "Get", URL: "https://cluster.example.test", Err: syscall.ECONNREFUSED},
		recordMap.Name: apierrors.NewServiceUnavailable("Kubernetes API warming up"),
	}
	client.PrependReactor("get", "configmaps", func(action kubetest.Action) (bool, runtime.Object, error) {
		name := action.(kubetest.GetAction).GetName()
		if err, exists := failures[name]; exists {
			delete(failures, name)
			return true, nil, err
		}
		return false, nil, nil
	})
	lkg, err := store.LoadStableLKG(context.Background(), key, release)
	if err != nil || len(failures) != 0 || !bytes.Equal(lkg, bytes.TrimSpace([]byte(data["forward.json"]))) {
		t.Fatalf("positive LKG was blocked by candidate state: %v", err)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() != "get" {
			t.Fatalf("read-only LKG validation mutated the cluster: %v", action)
		}
	}
	for _, test := range []struct {
		name string
		edit func(*declarativerelease.PlanRelease)
	}{
		{"config SHA", func(r *declarativerelease.PlanRelease) { r.ExpectedPreviousConfigSHA = strings.Repeat("9", 40) }},
		{"manifest SHA", func(r *declarativerelease.PlanRelease) { r.ExpectedPreviousManifestSHA = strings.Repeat("9", 40) }},
		{"OCI revision", func(r *declarativerelease.PlanRelease) { r.ExpectedPreviousOCIRevision = strings.Repeat("9", 40) }},
		{"image digest", func(r *declarativerelease.PlanRelease) { r.ExpectedPreviousImageDigest = testDigest }},
		{"image reference", func(r *declarativerelease.PlanRelease) { r.Artifact.Repository = "ghcr.io/example/other" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			drifted := release
			test.edit(&drifted)
			_, err := store.LoadStableLKG(context.Background(), key, drifted)
			if err == nil || !strings.Contains(err.Error(), test.name) || !strings.Contains(err.Error(), monitor.RecordDigest) {
				t.Fatalf("identity drift lacks a record-bound error: %v", err)
			}
		})
	}
	wrongName := monitorRecordNameFromDigest(key.Component, otherDigest)
	recordMap = recordMap.DeepCopy()
	recordMap.Name = wrongName
	if _, err := client.CoreV1().ConfigMaps("fugue-system").Create(context.Background(), recordMap, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	state.Data["recordName"] = wrongName
	if _, err := client.CoreV1().ConfigMaps("fugue-system").Update(context.Background(), state, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadStableLKG(context.Background(), key, release); err == nil || !strings.Contains(err.Error(), "pointer does not match") {
		t.Fatalf("mismatched stable record pointer was accepted: %v", err)
	}
}

func TestStableLKGReadTransportClassification(t *testing.T) {
	resource := schema.GroupResource{Resource: "configmaps"}
	for _, err := range []error{apierrors.NewForbidden(resource, "release", fmt.Errorf("denied")),
		apierrors.NewNotFound(resource, "release"), fmt.Errorf("monitor pointer is invalid")} {
		if retryableKubernetesRead(fmt.Errorf("prepare: %w", err)) {
			t.Fatalf("permanent error was classified as retryable: %v", err)
		}
	}
}

func TestCanaryResultIsImmutableRecordBoundAndFresh(t *testing.T) {
	key := Key{Component: "edge-control-de", Group: "de"}
	record, err := NewReleaseRecord(key, testSHA, testDigest, testDigest, otherDigest, testDigest)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0).UTC()
	result, err := NewCanaryResult(record, HealthHealthy, testDigest, now, now.Add(30*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := result.Validate(now.Add(29 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := result.Validate(now.Add(31 * time.Second)); err == nil {
		t.Fatal("expired canary result was accepted")
	}
	result.RecordDigest = otherDigest
	if err := result.Validate(now); err == nil {
		t.Fatal("record drift did not invalidate canary result digest")
	}
}

func TestObjectNamesRemainComponentAndGroupScoped(t *testing.T) {
	de := Key{Component: "edge-control", Group: "edge-pool-a"}
	us := Key{Component: "edge-control", Group: "edge-pool-b"}
	if statusName(de) == statusName(us) || CanaryResultObjectName(de) == CanaryResultObjectName(us) {
		t.Fatal("group-scoped objects collided")
	}
}

func TestLocalHealthCoversEveryDeclaredDaemonSetArtifact(t *testing.T) {
	now := time.Unix(500, 0).UTC()
	image := "ghcr.io/example/fugue-edge@" + testDigest
	target := declarativerelease.TargetIdentity{ConfigSHA: testSHA, ManifestSHA: testSHA, OCIRevision: testSHA, ImageRef: image}
	release := declarativerelease.PlanRelease{
		ComponentID: "edge-worker-de",
		Workload:    declarativerelease.Workload{Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front", Container: "edge-front"},
		ArtifactTargets: []declarativerelease.ArtifactTarget{
			{Kind: "DaemonSet", Namespace: "fugue-system", Name: "edge-front", Container: "edge-front", ContainerType: "container"},
			{Kind: "DaemonSet", Namespace: "fugue-system", Name: "worker-a", Container: "edge", ContainerType: "container"},
			{Kind: "DaemonSet", Namespace: "fugue-system", Name: "worker-a", Container: "identity", ContainerType: "init-container"},
			{Kind: "DaemonSet", Namespace: "fugue-system", Name: "worker-b", Container: "edge", ContainerType: "container"},
			{Kind: "DaemonSet", Namespace: "fugue-system", Name: "worker-b", Container: "identity", ContainerType: "init-container"},
		},
		Health: []declarativerelease.HealthProbe{{Type: "daemonset", Name: "edge-front"}, {Type: "daemonset", Name: "worker-a"}, {Type: "daemonset", Name: "worker-b"}},
	}
	objects := []runtime.Object{}
	for _, fixture := range []struct {
		name       string
		containers []string
		init       []string
	}{{"edge-front", []string{"edge-front"}, nil}, {"worker-a", []string{"edge"}, []string{"identity"}}, {"worker-b", []string{"edge"}, []string{"identity"}}} {
		labels := map[string]string{"fixture": fixture.name}
		containers := make([]corev1.Container, 0, len(fixture.containers))
		statuses := make([]corev1.ContainerStatus, 0, len(fixture.containers))
		for _, name := range fixture.containers {
			containers = append(containers, corev1.Container{Name: name, Image: image})
			statuses = append(statuses, corev1.ContainerStatus{Name: name, ImageID: image, Ready: true})
		}
		initContainers := make([]corev1.Container, 0, len(fixture.init))
		initStatuses := make([]corev1.ContainerStatus, 0, len(fixture.init))
		for _, name := range fixture.init {
			initContainers = append(initContainers, corev1.Container{Name: name, Image: image})
			initStatuses = append(initStatuses, corev1.ContainerStatus{Name: name, ImageID: image, Ready: true})
		}
		objects = append(objects,
			&appsv1.DaemonSet{
				ObjectMeta: metav1.ObjectMeta{Name: fixture.name, Namespace: "fugue-system", Generation: 1, Annotations: map[string]string{"fugue.pro/production-config-sha": testSHA}},
				Spec:       appsv1.DaemonSetSpec{Selector: &metav1.LabelSelector{MatchLabels: labels}, Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels, Annotations: map[string]string{"fugue.pro/oci-revision": testSHA}}, Spec: corev1.PodSpec{Containers: containers, InitContainers: initContainers}}},
				Status:     appsv1.DaemonSetStatus{ObservedGeneration: 1, DesiredNumberScheduled: 1, CurrentNumberScheduled: 1, UpdatedNumberScheduled: 1, NumberReady: 1, NumberAvailable: 1},
			},
			&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: fixture.name + "-pod", Namespace: "fugue-system", Labels: labels},
				Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}, ContainerStatuses: statuses, InitContainerStatuses: initStatuses},
			},
		)
	}
	workerBPod := objects[len(objects)-1].(*corev1.Pod)
	workerBPod.Status.ContainerStatuses[0].RestartCount = 3
	client := fake.NewSimpleClientset(objects...)
	store := &KubeStore{client: client}
	if health := store.localHealth(context.Background(), release, target, nil, now); health.State != HealthHealthy {
		t.Fatalf("healthy component classified as %+v", health)
	}
	worker, err := client.AppsV1().DaemonSets("fugue-system").Get(context.Background(), "worker-b", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	worker.Status.NumberReady = 0
	if _, err := client.AppsV1().DaemonSets("fugue-system").UpdateStatus(context.Background(), worker, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	health := store.localHealth(context.Background(), release, target, nil, now)
	if health.State != HealthDegraded || !strings.Contains(health.Reason, "worker-b") {
		t.Fatalf("unhealthy auxiliary worker was not attributed: %+v", health)
	}
}

func TestLocalHealthUsesPodTemplateLabelsForBroadDeploymentSelector(t *testing.T) {
	now := time.Unix(600, 0).UTC()
	image := "ghcr.io/example/fugue-api@" + testDigest
	target := declarativerelease.TargetIdentity{ConfigSHA: testSHA, ManifestSHA: testSHA, OCIRevision: testSHA, ImageRef: image}
	release := declarativerelease.PlanRelease{
		ComponentID: "api",
		Workload: declarativerelease.Workload{
			Kind: "Deployment", Namespace: "fugue-system", Name: "fugue-fugue-api", Container: "api",
		},
		Health: []declarativerelease.HealthProbe{{Type: "deployment", Name: "fugue-fugue-api"}},
	}
	broad := map[string]string{"app.kubernetes.io/instance": "fugue", "app.kubernetes.io/name": "fugue"}
	apiLabels := map[string]string{"app.kubernetes.io/component": "api", "app.kubernetes.io/instance": "fugue", "app.kubernetes.io/name": "fugue"}
	controllerLabels := map[string]string{"app.kubernetes.io/component": "controller", "app.kubernetes.io/instance": "fugue", "app.kubernetes.io/name": "fugue"}
	readyPod := func(name string, podLabels map[string]string, container string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "fugue-system", Labels: podLabels},
			Status: corev1.PodStatus{
				Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: container, ImageID: image, Ready: true}},
			},
		}
	}
	replicas := int32(2)
	apiOne := readyPod("api-1", apiLabels, "api")
	apiOne.Status.ContainerStatuses[0].RestartCount = 3
	client := fake.NewSimpleClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "fugue-fugue-api", Namespace: "fugue-system", Generation: 1, Annotations: map[string]string{"fugue.pro/production-config-sha": testSHA}},
			Spec: appsv1.DeploymentSpec{
				Replicas: &replicas, Selector: &metav1.LabelSelector{MatchLabels: broad},
				Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: apiLabels, Annotations: map[string]string{"fugue.pro/oci-revision": testSHA}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: image}}}},
			},
			Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: 2, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2},
		},
		apiOne,
		readyPod("api-2", apiLabels, "api"),
		readyPod("controller-1", controllerLabels, "controller"),
	)
	store := &KubeStore{client: client}
	if health := store.localHealth(context.Background(), release, target, nil, now); health.State != HealthHealthy {
		t.Fatalf("broad workload selector or historical restart changed health: %+v", health)
	}
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		terminal := readyPod("old-"+strings.ToLower(string(phase)), apiLabels, "api")
		terminal.Status.Phase = phase
		terminal.Status.Conditions = nil
		terminal.Status.ContainerStatuses = nil
		if _, err := client.CoreV1().Pods("fugue-system").Create(context.Background(), terminal, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if health := store.localHealth(context.Background(), release, target, nil, now); health.State != HealthHealthy {
		t.Fatalf("terminal historical pods blocked healthy replacement: %+v", health)
	}
	for _, phase := range []corev1.PodPhase{corev1.PodPending, corev1.PodUnknown} {
		active := readyPod("extra", apiLabels, "api")
		active.Status.Phase = phase
		if _, err := client.CoreV1().Pods("fugue-system").Create(context.Background(), active, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if health := store.localHealth(context.Background(), release, target, nil, now); health.State != HealthDegraded {
			t.Fatalf("non-terminal %s pod was incorrectly ignored", phase)
		}
		if _, err := store.oneWorkloadHealth(context.Background(), release, target, "deployment", release.Workload.Name); err == nil {
			t.Fatal("component health ignored non-terminal pod")
		}
		if err := client.CoreV1().Pods("fugue-system").Delete(context.Background(), "extra", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	pod, err := client.CoreV1().Pods("fugue-system").Get(context.Background(), "api-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses[0].ImageID = ""
	if _, err := client.CoreV1().Pods("fugue-system").UpdateStatus(context.Background(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	health := store.localHealth(context.Background(), release, target, nil, now)
	if health.State != HealthDegraded || !strings.Contains(health.Reason, "lacks immutable image identity") {
		t.Fatalf("missing runtime image identity was accepted: %+v", health)
	}
	pod.Status.ContainerStatuses[0].ImageID = image
	if _, err := client.CoreV1().Pods("fugue-system").UpdateStatus(context.Background(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods("fugue-system").Create(context.Background(), readyPod("api-collision", apiLabels, "api"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	health = store.localHealth(context.Background(), release, target, nil, now)
	if health.State != HealthDegraded || !strings.Contains(health.Reason, "inventory") {
		t.Fatalf("same-template label collision was not rejected: %+v", health)
	}
}
