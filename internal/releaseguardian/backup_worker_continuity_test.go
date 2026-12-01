package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/productioncontrol"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRegistryRehomeBackupContinuityBindsProviderPodAndCompletion(t *testing.T) {
	const (
		namespaceUID = "76e9d19f-70f5-4046-abc2-b2fd17adde35"
		podUID       = "9efefa77-67f6-4c1b-acb2-fdbd050e11c7"
		podName      = "fixture-backup-worker-01"
	)
	images := map[string]registryTestContent{}
	old, _ := registryImageFixture(t, images, "fixture/continuity", strings.Repeat("2", 40), false)
	current, _ := registryImageFixture(t, images, "fixture/continuity", strings.Repeat("3", 40), true)
	raw, _, _ := rehomeArchiveFixture(t, old, current, "backup worker")
	pin := digest(raw)
	archive, err := readReleaseRecoveryArchive(raw, pin)
	if err != nil {
		t.Fatal(err)
	}
	id := recoveryWorkloadKey(archive.forward.workload).resource
	database := productioncontrol.BackupExecutionObserver{SystemID: "1", Database: "fixture", Role: "observer"}
	for _, tc := range []struct {
		mode string
		want string
	}{
		{"complete", ""},
		{"wrong namespace", "namespace does not match"},
		{"wrong actual image", "cannot match the actual Worker image"},
		{"custom hostname", "cannot bind"},
		{"readiness fails", "readiness probe failed"},
		{"scan only", "no completed run"},
		{"other owner epoch", "owner, grant or PostgreSQL observation window changed"},
		{"Pod changes after completion", "changed during observation"},
		{"mismatched completion", "does not match the exact ready Worker"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := t.Context()
			client := fakeRehomeProvider(t, raw, archive)
			deps := client.AppsV1().Deployments(id.Namespace)
			d, err := deps.Get(ctx, id.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			d.Status.Replicas = 1
			d.Spec.Template.Labels = map[string]string{"app": "backup-worker"}
			if _, err := deps.Update(ctx, d, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: id.Namespace, UID: namespaceUID}}
			if _, err := client.CoreV1().Namespaces().Create(ctx, ns, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			kube := productioncontrol.ParticipationKubernetesBinding{
				Endpoint: "https://kube.example.test:6443", CADigest: testDigest, NamespaceUID: namespaceUID,
			}
			rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: id.Namespace, Name: "fixture-worker", UID: "rs-uid",
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(d, appsv1.SchemeGroupVersion.WithKind("Deployment"))}}}
			if _, err := client.AppsV1().ReplicaSets(id.Namespace).Create(ctx, rs, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			owner, started, finished, scan := now.Add(-time.Hour), now.Add(-2*time.Minute), now.Add(-30*time.Second), now.Add(-10*time.Second)
			spec := *d.Spec.Template.Spec.DeepCopy()
			statuses := func(containers []corev1.Container) []corev1.ContainerStatus {
				out := make([]corev1.ContainerStatus, 0, len(containers))
				for _, c := range containers {
					out = append(out, corev1.ContainerStatus{Name: c.Name, ImageID: c.Image, Ready: true,
						State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}}})
				}
				return out
			}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: id.Namespace, Name: podName, UID: podUID,
				ResourceVersion: "20", Labels: d.Spec.Template.Labels,
				OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))}},
				Spec: spec, Status: corev1.PodStatus{PodIP: "192.0.2.15", Phase: corev1.PodRunning,
					Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
					ContainerStatuses: statuses(spec.Containers), InitContainerStatuses: statuses(spec.InitContainers)}}
			switch tc.mode {
			case "wrong namespace":
				kube.NamespaceUID = "bbbbbbbb-7c78-4442-8698-101ce758eda0"
			case "wrong actual image":
				pod.Status.ContainerStatuses[0].ImageID = "unrelated"
			case "custom hostname":
				pod.Spec.Hostname = "another-host"
			}
			if _, err := client.CoreV1().Pods(id.Namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			client.ClearActions()
			uid := podUID
			queue := productioncontrol.BackupExecutionObservation{Provider: database, Resource: productioncontrol.BackupExecutionQueueResource,
				Owner: "worker", WorkerScanCapable: true, OwnerAt: &owner, ScanPodUID: &uid, ScanAt: &scan}
			probed := false
			got, err := observeBackupWorkerContinuity(ctx, client, kube, database, raw, pin, "global",
				func(_ context.Context, address, host, path, expected string) (string, error) {
					probed = true
					if address != "192.0.2.15:9090" || host != "" || path != "/readyz" || expected != "ok" {
						t.Fatalf("unexpected readiness request: %s %s %s %s", address, host, path, expected)
					}
					if tc.mode == "readiness fails" {
						return "", errors.New("not ready")
					}
					return testDigest, nil
				},
				func(context.Context) (productioncontrol.BackupExecutionObservation, error) {
					if probed {
						t.Fatal("initial owner observation happened after readiness")
					}
					queue.ObservedAt = time.Now().UTC()
					return queue, nil
				},
				func(_ context.Context, name, uid string, floor time.Time) (productioncontrol.BackupPostgresArtifactObservation, error) {
					if !probed || tc.mode == "readiness fails" || name != podName || uid != podUID || !floor.Equal(started.Add(registryRehomeBackupClockSkew)) {
						t.Fatalf("completion proof not scoped to the verified Worker: %s %s %s", name, uid, floor)
					}
					out := productioncontrol.BackupPostgresArtifactObservation{BackupExecutionObservation: queue,
						PodName: name, FinishedAt: finished, ArtifactCount: 1, BytesWritten: 2048}
					out.ObservedAt = time.Now().UTC()
					switch tc.mode {
					case "scan only":
						return out, errors.New("no completed run")
					case "other owner epoch":
						next := owner.Add(time.Second)
						out.OwnerAt = &next
					case "mismatched completion":
						out.PodName = "some-other-pod"
					case "Pod changes after completion":
						pod = pod.DeepCopy()
						pod.ResourceVersion = "21"
						if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), pod, id.Namespace); err != nil {
							t.Fatal(err)
						}
					}
					return out, nil
				})
			if tc.want == "" {
				if err != nil || got.Artifact.BytesWritten != 2048 || got.Pod.UID != podUID || got.Readiness.PodUID != podUID ||
					got.Deployment != recoveryRef(d) || got.Source.ArchiveDigest != pin || got.Rollback != archive.rollback.version.Monitor.RecordDigest {
					t.Fatalf("incomplete continuity report: %+v (%v)", got, err)
				}
				retained, err := json.Marshal(got)
				if err != nil {
					t.Fatal(err)
				}
				for _, tc := range []struct{ mode, expected string }{
					{"new scan", ""}, {"replayed scans", "no later durable scan"},
					{"ownership switched while polling", "owner, grant, primary or database clock changed"},
					{"another Pod scanned", "no fresh scan"},
					{"mutated retained pin", "differs from the independently pinned bytes"},
					{"no baseline artifact", "invalid backup Worker baseline"},
					{"container restarted", "same Worker release, Pod, container and retained rollback"},
				} {
					t.Run(tc.mode, func(t *testing.T) {
						ctx, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
						defer cancel()
						retained, retainedPin := retained, digest(retained)
						switch tc.mode {
						case "mutated retained pin":
							retainedPin = testDigest
						case "no baseline artifact":
							tampered := got
							tampered.Artifact.BytesWritten = 0
							retained, _ = json.Marshal(tampered)
							retainedPin = digest(retained)
						case "container restarted":
							tampered := got
							tampered.ContainerStartedAt = got.ContainerStartedAt.Add(-time.Second)
							retained, _ = json.Marshal(tampered)
							retainedPin = digest(retained)
						}
						var reads int
						var readiness bool
						var postReady time.Time
						result, err := compareBackupWorkerContinuity(ctx, client, kube, database, raw, pin, "global", retained, retainedPin,
							func(_ context.Context, address, host, path, expected string) (string, error) {
								if reads != 1 || address != "192.0.2.15:9090" || host != "" || path != "/readyz" || expected != "ok" {
									t.Fatal("fresh readiness did not follow an exact pre-probe ownership check")
								}
								readiness = true
								return testDigest, nil
							},
							func(context.Context) (productioncontrol.BackupExecutionObservation, error) {
								reads++
								result := queue
								result.ObservedAt = time.Now().UTC()
								switch {
								case reads == 1 && readiness:
									t.Fatal("pre-probe ownership check came after readiness")
								case reads >= 2 && !readiness:
									t.Fatal("later database observation came before readiness")
								case reads == 2:
									postReady = result.ObservedAt
									// This scan exceeds the retained floor but happened before
									// the post-probe database read. It cannot pass.
									tooEarly := postReady.Add(-time.Millisecond)
									result.ScanAt = &tooEarly
								case reads >= 4:
									if tc.mode == "ownership switched while polling" {
										newOwner := owner.Add(time.Second)
										result.OwnerAt = &newOwner
									}
									if tc.mode != "replayed scans" {
										progress := result.ObservedAt
										result.ScanAt = &progress
									}
									if tc.mode == "another Pod scanned" {
										other := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
										result.ScanPodUID = &other
									}
								}
								return result, nil
							}, time.Millisecond)
						if tc.expected == "" {
							if err != nil || reads != 4 || result.Queue.ScanAt == nil || !result.Queue.ScanAt.After(postReady) ||
								!result.ScanFloor.Equal(postReady) || result.BaselineDigest != retainedPin || result.Pod.UID != podUID {
								t.Fatalf("unbound comparison: %+v (%v, reads %d)", result, err, reads)
							}
						} else if err == nil || !strings.Contains(err.Error(), tc.expected) || result.Pod.UID != "" {
							t.Fatalf("unsafe comparison: %+v (%v, expected %q)", result, err, tc.expected)
						}
					})
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) || got.Pod.UID != "" {
				t.Fatalf("unsafe continuity report: %+v (%v, expected %q)", got, err, tc.want)
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "list" {
					t.Fatalf("attempted provider write: %v", action)
				}
			}
		})
	}
}
