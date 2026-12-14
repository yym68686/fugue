package releaseguardian

import (
	"fmt"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
	"fugue/internal/edgegroupfront"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestStaticWorkerPairRequiresBothImmutableListeners(t *testing.T) {
	a, b := strings.Repeat("a", 40), strings.Repeat("b", 40)
	ai, bi := "sha256:"+strings.Repeat("1", 64), "sha256:"+strings.Repeat("2", 64)
	j := edgegroupfront.NodeWorkerJournal{
		Recipient:      edgegroupfront.NativeRecipient{Group: "group", Node: "node", PodUID: "front-uid"},
		FixedTransport: true, ProbeServiceUID: "independent",
		Expected:  edgegroupfront.ActivationState{ActiveSlot: "a", WorkerSourceCommit: a, WorkerImageDigest: ai},
		Candidate: edgegroupfront.ActivationRepairRelease{Slot: "b", WorkerSourceCommit: b, WorkerImageDigest: bi},
	}
	release := declarativerelease.PlanRelease{ComponentID: "edge-worker-fixture", Workload: declarativerelease.Workload{
		APIVersion: "apps/v1", Kind: "DaemonSet", Name: "worker", Namespace: "test", Container: "edge", RolloutMode: "on-delete",
	}}
	const prefix = "FUGUE_EDGE_FRONT_"
	raw := fmt.Sprintf(`{"schema":"fugue.worker-transport-fixed/v1","group":"group","node":"node","retained":[{"slot":"a","source":%q,"image":%q},{"slot":"b","source":%q,"image":%q}]}`, a, ai, b, bi)
	front := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "test", UID: "front-uid"}, Spec: corev1.PodSpec{NodeName: "node", Containers: []corev1.Container{{Name: "edge-front", Env: []corev1.EnvVar{
		{Name: prefix + "WORKER_TRANSPORT", Value: raw},
		{Name: prefix + "NODE_HOST", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "status.hostIP"}}},
		{Name: prefix + "SLOT_A_HTTP_PORT", Value: "18080"}, {Name: prefix + "SLOT_A_HTTPS_PORT", Value: "18443"},
		{Name: prefix + "SLOT_B_HTTP_PORT", Value: "28080"}, {Name: prefix + "SLOT_B_HTTPS_PORT", Value: "28443"},
	}}}}}
	match := func(journal edgegroupfront.NodeWorkerJournal, observed *corev1.Pod) bool {
		return fixedWorkerReleaseScope(release, journal, "worker", "test", true, observed)
	}
	if !match(j, &front) {
		t.Fatal("independently observed static pair did not qualify")
	}
	if match(j, nil) {
		t.Fatal("legacy witness cannot qualify the pair")
	}
	back := j
	back.Expected.ActiveSlot, back.Expected.WorkerSourceCommit, back.Expected.WorkerImageDigest = "b", b, bi
	back.Candidate.Slot, back.Candidate.WorkerSourceCommit, back.Candidate.WorkerImageDigest = "a", a, ai
	if !match(back, &front) {
		t.Fatal("reverse direction lost the same binding")
	}
	for name, change := range map[string]func(*corev1.Pod){
		"other recipient":   func(p *corev1.Pod) { p.UID = "other" },
		"other node":        func(p *corev1.Pod) { p.Spec.NodeName = "other" },
		"wrong host source": func(p *corev1.Pod) { p.Spec.Containers[0].Env[1].ValueFrom.FieldRef.FieldPath = "status.podIP" },
		"old overlap port":  func(p *corev1.Pod) { p.Spec.Containers[0].Env[3].Value = "38443" },
		"candidate port":    func(p *corev1.Pod) { p.Spec.Containers[0].Env[4].Value = "18080" },
		"target override": func(p *corev1.Pod) {
			c := &p.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: prefix + "SLOT_B_HTTPS_ADDR", Value: "other:28443"})
		},
		"duplicate transport": func(p *corev1.Pod) { c := &p.Spec.Containers[0]; c.Env = append(c.Env, c.Env[0]) },
	} {
		t.Run(name, func(t *testing.T) {
			p := front.DeepCopy()
			change(p)
			if match(j, p) {
				t.Fatal("accepted a different physical listener")
			}
		})
	}
	for _, invalid := range []string{strings.Replace(raw, ai, bi, 1), strings.Replace(raw, b, a, 1), strings.Replace(raw, "fixed/v1", "fixed/v2", 1), strings.Replace(raw, "{", `{"node":"other",`, 1), strings.Replace(raw, `"node":"node"`, `"node":"other"`, 1)} {
		p := front.DeepCopy()
		p.Spec.Containers[0].Env[0].Value = invalid
		if match(j, p) {
			t.Fatalf("accepted incompatible transport %s", invalid)
		}
	}
	j.ProbeServiceUID = ""
	if match(j, &front) {
		t.Fatal("accepted a handoff without a second ingress")
	}
}
