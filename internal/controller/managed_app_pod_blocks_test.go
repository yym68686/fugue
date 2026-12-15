package controller

import (
	"context"
	"encoding/json"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func volumeBlockFixture(now time.Time) (kubePod, kubeEvent) {
	var pod kubePod
	pod.Metadata.Name = "sample-pod"
	pod.Metadata.CreationTimestamp = now.Add(-time.Minute)
	pod.ObservedUID = "current-pod"
	pod.Spec.NodeName = "node-a"
	pod.Status.Phase = "Pending"
	event := kubeEvent{Reason: "FailedAttachVolume", Message: "volume provider reports missing target node", LastTimestamp: now.Format(time.RFC3339Nano)}
	event.InvolvedObject.Kind = "Pod"
	event.InvolvedObject.Name = pod.Metadata.Name
	event.InvolvedObject.UID = pod.ObservedUID
	return pod, event
}

func TestVolumeBlockRequiresCurrentUnstartedPodAndRecentEvidence(t *testing.T) {
	now := time.Now().UTC()
	for _, tc := range []struct {
		name   string
		modify func(*kubePod, *kubeEvent)
		want   bool
	}{
		{"attach error", func(*kubePod, *kubeEvent) {}, true},
		{"mount error", func(_ *kubePod, e *kubeEvent) { e.Reason = "FailedMount" }, true},
		{"previous pod", func(_ *kubePod, e *kubeEvent) { e.InvolvedObject.UID = "previous-pod" }, false},
		{"missing uid", func(p *kubePod, _ *kubeEvent) { p.ObservedUID = "" }, false},
		{"old warning", func(_ *kubePod, e *kubeEvent) { e.LastTimestamp = now.Add(-6 * time.Minute).Format(time.RFC3339Nano) }, false},
		{"unrelated warning", func(_ *kubePod, e *kubeEvent) { e.Reason = "FailedScheduling" }, false},
		{"recovered", func(p *kubePod, _ *kubeEvent) { p.Status.Phase = "Running" }, false},
		{"terminating", func(p *kubePod, _ *kubeEvent) { p.Metadata.DeletionTimestamp = now.Format(time.RFC3339Nano) }, false},
		{"already started init", func(p *kubePod, _ *kubeEvent) {
			p.Status.InitContainerStatuses = []kubeContainerStatus{{State: kubeRuntimeState{Terminated: &kubeStateDetail{ExitCode: 0}}}}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, event := volumeBlockFixture(now)
			tc.modify(&pod, &event)
			got := podVolumeMountFailureMessage(pod, []kubeEvent{event}, now)
			testkit.Requiref(t, (got != "") == tc.want, "message=%q, want evidence=%v", got, tc.want)
		})
	}
}

func TestRolloutWaitsRequireContinuousPodIdentityAndCause(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 9, 1, 17, 0, 0, 0, time.UTC)
	var waits rolloutPodWaits
	a := podBlock{podBlockKey{"pending", "uid-a", schedulingBlock}, "insufficient cpu"}
	b := podBlock{podBlockKey{"pending", "uid-b", schedulingBlock}, "insufficient cpu"}
	c := podBlock{podBlockKey{"standby", "uid-c", schedulingBlock}, "pending"}
	missing := podBlock{podBlockKey{"no-uid", "", schedulingBlock}, "pending"}
	volume := podBlock{podBlockKey{"pending", "uid-b", volumeBlock}, "attach blocked"}
	checkWait := func(elapsed time.Duration, blocks ...podBlock) {
		t.Helper()
		_, err := waits.observe(start.Add(elapsed), blocks)
		mustNoErr(t, err)
	}
	checkWait(0, missing, a)
	checkWait(30*time.Second, missing, b)
	checkWait(60*time.Second-time.Millisecond, c, b)
	b.detail = "节点资源不足"
	blocked, err := waits.observe(start.Add(time.Minute), []podBlock{c, b})
	testkit.ErrContains(t, err, "rollout scheduling blocked for 30s", "persistent scheduler block")
	testkit.Equal(t, blocked, b, "wrong replica failed")
	testkit.ErrContains(t, err, b.detail, "missing current diagnostic")
	checkWait(time.Minute, volume)
	checkWait(2*time.Minute, volume)
	checkWait(3 * time.Minute)
	checkWait(4*time.Minute, volume)
	checkWait(3*time.Minute, volume)
	checkWait(4*time.Minute, volume)
	blocked, err = waits.observe(start.Add(5*time.Minute), []podBlock{volume})
	testkit.ErrContains(t, err, "rollout volume attachment blocked for 2m0s", "persistent volume block")
	testkit.Equal(t, blocked, volume, "lost volume identity")
	checkWait(6 * time.Minute)
	checkWait(7*time.Minute, b)
	checkWait(8*time.Minute, c)
}

func TestVolumeBlockUsesNewestEventRegardlessOfListOrder(t *testing.T) {
	now := time.Now().UTC()
	pod, warning := volumeBlockFixture(now)
	recovered := warning
	recovered.Reason = "SuccessfulMountVolume"
	recovered.LastTimestamp = now.Add(-time.Second).Format(time.RFC3339Nano)
	testkit.Require(t, podVolumeMountFailureMessage(pod, []kubeEvent{warning, recovered}, now) != "", "old recovery hid a new failure")
	recovered.LastTimestamp = warning.LastTimestamp
	for _, events := range [][]kubeEvent{{warning, recovered}, {recovered, warning}} {
		testkit.Equal(t, podVolumeMountFailureMessage(pod, events, now), "", "ambiguous event order cannot prove failure")
	}
	warning.LastTimestamp = now.Add(-time.Second).Format(time.RFC3339Nano)
	testkit.Equal(t, podVolumeMountFailureMessage(pod, []kubeEvent{recovered, warning}, now), "", "historical warning must clear on recovery")
}

func TestDeploymentVolumeBlockReadsEventsOnlyForCurrentPendingPods(t *testing.T) {
	now := time.Now().UTC()
	pod, event := volumeBlockFixture(now)
	reads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads++
		testkit.Checkf(t, r.URL.Query().Get("fieldSelector") == "involvedObject.name=sample-pod,involvedObject.kind=Pod", "unexpected selector %s", r.URL.RawQuery)
		_ = json.NewEncoder(w).Encode(kubeEventList{Items: []kubeEvent{event}})
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL}
	blocks := deploymentPodBlocks(context.Background(), client, "tenant-demo", []kubePod{pod}, kubeDeployment{}, now)
	if len(blocks) != 1 || blocks[0].podBlockKey != (podBlockKey{"sample-pod", "current-pod", volumeBlock}) || blocks[0].detail == "" || reads != 1 {
		t.Fatalf("blocks=%+v reads=%d", blocks, reads)
	}
	pod.Status.Phase = "Running"
	blocks = deploymentPodBlocks(context.Background(), client, "tenant-demo", []kubePod{pod}, kubeDeployment{}, now)
	testkit.Require(t, len(blocks) == 0 && reads == 1, "recovered pod caused event reads")
}
