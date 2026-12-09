package sshkube

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"fugue/internal/managedssh"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/httpstream"
)

func TestKubernetesExecutorRequiresExactWorkloadIdentity(test *testing.T) {
	target := managedssh.Target{TenantID: "tenant", AppID: "app", Namespace: "workloads", PodName: "workspace", PodUID: "pod-uid", Container: "workspace", ContainerID: "containerd://container-id"}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "workspace", UID: "pod-uid", Labels: map[string]string{"fugue.pro/tenant-id": "tenant", "fugue.pro/app-id": "app"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "workspace"}}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "workspace", ContainerID: "containerd://container-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
	if err := validatePodTarget(pod, target); err != nil {
		test.Fatal(err)
	}
	for name, mutate := range map[string]func(*corev1.Pod){
		"tenant":            func(candidate *corev1.Pod) { candidate.Labels["fugue.pro/tenant-id"] = "other" },
		"app":               func(candidate *corev1.Pod) { candidate.Labels["fugue.pro/app-id"] = "other" },
		"pod reuse":         func(candidate *corev1.Pod) { candidate.UID = "new-uid" },
		"container restart": func(candidate *corev1.Pod) { candidate.Status.ContainerStatuses[0].ContainerID = "new-container" },
		"sidecar":           func(candidate *corev1.Pod) { candidate.Spec.Containers[0].Name = "sidecar" },
		"stopped":           func(candidate *corev1.Pod) { candidate.Status.ContainerStatuses[0].State.Running = nil },
		"deleting":          func(candidate *corev1.Pod) { value := metav1.NewTime(time.Now()); candidate.DeletionTimestamp = &value },
		"host network":      func(candidate *corev1.Pod) { candidate.Spec.HostNetwork = true },
		"host pid":          func(candidate *corev1.Pod) { candidate.Spec.HostPID = true },
		"privileged": func(candidate *corev1.Pod) {
			value := true
			candidate.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: &value}
		},
	} {
		test.Run(name, func(test *testing.T) {
			candidate := pod.DeepCopy()
			mutate(candidate)
			if err := validatePodTarget(candidate, target); err == nil {
				test.Fatal("unsafe target accepted")
			}
		})
	}
}

func TestPrepareOnlyRetriesBoundedTransientFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason string
		calls  int
	}{
		{"deadline", context.DeadlineExceeded, "deadline", 2},
		{"throttle", apierrors.NewTooManyRequests("test", 0), "throttled", 2},
		{"retry after outside budget", apierrors.NewTooManyRequests("test", 5), "throttled", 1},
		{"service unavailable", apierrors.NewServiceUnavailable("test"), "service_unavailable", 2},
		{"websocket upgrade status", &httpstream.UpgradeFailureError{Cause: &apierrors.StatusError{ErrStatus: metav1.Status{Code: http.StatusServiceUnavailable}}}, "service_unavailable", 2},
		{"authorization", apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "fixture", errors.New("test")), "forbidden", 1},
		{"replacement", managedssh.ErrUnauthorized, "binding", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			calls := 0
			result, err := prepareWithRetry(context.Background(), func(context.Context) (managedssh.PreparedExecution, error) {
				calls++
				return nil, runtimeCheckFailure("bound_before", tc.err)
			})
			testkit.Requiref(t, !(result != nil || calls != tc.calls || managedssh.RuntimeFailureReason(err) != "bound_before:"+tc.reason), "preparation calls=%d, result=%v error=%v", calls, result, err)
		})
	}
}
