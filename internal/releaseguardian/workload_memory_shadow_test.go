package releaseguardian

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

const workloadMemoryFixture = `{
	"apiVersion":"constraints.fugue.dev/v1","kind":"WorkloadMemoryPolicy",
	"controlPlaneNamespace":"fugue-system","controllerServiceAccount":"controller",
	"defaultMemoryRequest":"64Mi","namespacePrefixes":["fg-"],"resizeExisting":true
}`

func workloadMemoryTestIdentity(namespace, name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: namespace, Name: name, ResourceVersion: "21", UID: types.UID(namespace + "/" + name)}
}

func workloadMemoryConfigFixture() *corev1.ConfigMap {
	config := &corev1.ConfigMap{
		ObjectMeta: workloadMemoryTestIdentity("fugue-system", workloadMemoryManager),
		Data:       map[string]string{"policy.json": workloadMemoryFixture},
	}
	config.Labels = map[string]string{workloadMemoryManagedBy: workloadMemoryManager}
	return config
}

func TestWorkloadMemoryShadowPlansLegacyActionsWithReadOnlyCalls(t *testing.T) {
	namespace := func(name string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: workloadMemoryTestIdentity("", name)}
	}
	terminating := namespace("fg-terminating")
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	ranges := func(namespace, name, manager string) *corev1.LimitRange {
		obj := &corev1.LimitRange{ObjectMeta: workloadMemoryTestIdentity(namespace, name)}
		obj.Labels = map[string]string{workloadMemoryManagedBy: manager}
		obj.Spec.Limits = []corev1.LimitRangeItem{{
			Type:           corev1.LimitTypeContainer,
			DefaultRequest: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Mi")},
		}}
		return obj
	}
	pod := func(name string, phase corev1.PodPhase, qos corev1.PodQOSClass) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: workloadMemoryTestIdentity("fg-update", name),
			Status:     corev1.PodStatus{Phase: phase, QOSClass: qos},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "default"}}},
		}
	}
	burstable := pod("burstable", corev1.PodRunning, corev1.PodQOSBurstable)
	burstable.Spec.Containers = append(burstable.Spec.Containers, corev1.Container{
		Name: "cap", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("32Mi")},
		},
	}, corev1.Container{
		Name: "explicit", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("16Mi")},
		},
	})
	stopping := pod("stopping", corev1.PodRunning, corev1.PodQOSBurstable)
	stopping.DeletionTimestamp = &now
	clusterRole := &rbacv1.ClusterRole{
		ObjectMeta: workloadMemoryTestIdentity("", workloadMemoryManager),
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"limitranges"}, Verbs: []string{"get", "list", "create"}}},
	}
	wideRole := &rbacv1.Role{
		ObjectMeta: workloadMemoryTestIdentity("fugue-system", workloadMemoryManager),
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}}},
	}
	kube := fake.NewSimpleClientset(workloadMemoryConfigFixture(), clusterRole, wideRole,
		namespace("fg-update"), namespace("fg-existing"), namespace("fg-collision"), namespace("fg-create"), namespace("system"), terminating,
		ranges("fg-update", workloadMemoryLimitName, workloadMemoryManager),
		ranges("fg-existing", "other-limit", "other"),
		ranges("fg-collision", workloadMemoryLimitName, "other"),
		burstable, pod("best-effort", corev1.PodRunning, corev1.PodQOSBestEffort),
		pod("not-running", corev1.PodPending, corev1.PodQOSBurstable), stopping,
	)
	giveWorkloadMemoryListsResourceVersions(t, kube, "")

	candidate := strings.Replace(workloadMemoryFixture, "64Mi", "128Mi", 1)
	got, err := ObserveWorkloadMemoryShadow(context.Background(), kube, "fugue-system", []byte(candidate))
	if err != nil {
		t.Fatal(err)
	}
	if !got.PolicyChanged || got.Before.DefaultMemoryRequest != "64Mi" || got.ConfigMap.ResourceVersion != "21" {
		t.Fatalf("wrong live predecessor or policy change: %+v", got)
	}
	var names, states []string
	for _, plan := range got.Namespaces {
		names = append(names, plan.Object.Name+"/"+plan.Disposition)
	}
	for _, item := range got.ControllerRBAC {
		states = append(states, item.State)
	}
	if !slices.Equal(states, []string{"matches-legacy", "missing", "different", "missing"}) {
		t.Fatalf("wrong controller RBAC comparison: %v", got.ControllerRBAC)
	}
	if !slices.Equal(names, []string{"fg-collision/ownership-conflict", "fg-create/managed", "fg-existing/existing-memory-admission-retained", "fg-update/managed"}) {
		t.Fatalf("wrong namespace dispositions: %v", names)
	}
	if got.Namespaces[0].LimitRange != nil || got.Namespaces[1].LimitRange.Action != "create" ||
		!slices.Equal(got.Namespaces[2].OtherDefaults, []string{"other-limit"}) {
		t.Fatalf("incorrect collision, creation, or alternate default: %+v", got.Namespaces)
	}
	changed := got.Namespaces[3]
	before := changed.LimitRange.Before.Limits[0].DefaultRequest.Memory()
	desired := changed.LimitRange.Desired.Limits[0].DefaultRequest.Memory()
	if changed.LimitRange.Action != "apply" || before.String() != "64Mi" || desired.String() != "128Mi" {
		t.Fatalf("incorrect LimitRange plan: %+v", changed.LimitRange)
	}
	if len(changed.Pods) != 2 || changed.Pods[0].Action != "requires-rollout" ||
		changed.Pods[1].Action != "resize-candidate" || changed.Pods[1].Rollback != "removing-an-added-request-in-place-is-unverified" {
		t.Fatalf("incorrect Pod plan: %+v", changed.Pods)
	}
	requests := changed.Pods[1].Requests
	if len(requests) != 2 || requests[0].Memory.String() != "128Mi" || requests[1].Container != "cap" || requests[1].Memory.String() != "32Mi" {
		t.Fatalf("existing requests or memory cap ignored: %+v", requests)
	}
	for _, action := range kube.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" {
			t.Fatalf("shadow took a write action: %+v", action)
		}
		if action.Matches("list", "pods") && action.GetNamespace() != "fg-update" && action.GetNamespace() != "fg-create" {
			t.Fatalf("read Pods in an excluded or blocked namespace: %+v", action)
		}
	}
}

func TestWorkloadMemoryShadowRejectsDriftAndPartialObservations(t *testing.T) {
	for _, failure := range []string{"truncated list", "policy drift", "duplicate field", "missing resize flag", "controller change"} {
		t.Run(failure, func(t *testing.T) {
			config := workloadMemoryConfigFixture()
			kube := fake.NewSimpleClientset(config)
			candidate := workloadMemoryFixture
			want := failure
			switch failure {
			case "truncated list":
				giveWorkloadMemoryListsResourceVersions(t, kube, "another-page")
				want = "inventory is incomplete"
			case "policy drift":
				giveWorkloadMemoryListsResourceVersions(t, kube, "")
				reads := 0
				kube.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
					reads++
					if reads == 1 {
						return false, nil, nil
					}
					updated := config.DeepCopy()
					updated.ResourceVersion = "22"
					return true, updated, nil
				})
				want = "changed during observation"
			case "duplicate field":
				candidate = strings.Replace(candidate, `"resizeExisting":true`, `"resizeExisting":false,"resizeExisting":true`, 1)
				want = "invalid WorkloadMemoryPolicy JSON"
			case "missing resize flag":
				candidate = strings.Replace(candidate, `,"resizeExisting":true`, "", 1)
				want = "resizeExisting"
			case "controller change":
				candidate = strings.Replace(candidate, `:"controller"`, `:"different-controller"`, 1)
				want = "controller identity change"
			}
			if _, err := ObserveWorkloadMemoryShadow(context.Background(), kube, "fugue-system", []byte(candidate)); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("observation error = %v, want %q", err, want)
			}
		})
	}
}

func giveWorkloadMemoryListsResourceVersions(t *testing.T, kube *fake.Clientset, continuation string) {
	t.Helper()
	kube.PrependReactor("list", "*", func(action ktesting.Action) (bool, runtime.Object, error) {
		resource, kind := action.GetResource(), action.(ktesting.ListActionImpl).GetKind()
		items, err := kube.Tracker().List(resource, kind, action.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		list, err := meta.ListAccessor(items)
		if err != nil {
			return true, nil, fmt.Errorf("fixture ListMeta: %w", err)
		}
		list.SetResourceVersion("30")
		list.SetContinue(continuation)
		return true, items, nil
	})
}
