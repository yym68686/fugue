package releaseguardian

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/testfixture/kubeadmission"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

func leaderRehomeFixture(t *testing.T) (declarativerelease.PlanRelease, declarativerelease.ResourceIdentity, *appsv1.Deployment, *corev1.Pod, *corev1.Pod, *coordinationv1.Lease) {
	t.Helper()
	id := declarativerelease.ResourceIdentity{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "fixture-system", Name: "elected-workload"}
	labels := map[string]string{"app": "elected-workload"}
	container := corev1.Container{Name: "main", Image: "registry.example.test/test/elected:fixture"}
	release := declarativerelease.PlanRelease{ComponentID: "elected-workload", Workload: declarativerelease.Workload{
		APIVersion: id.APIVersion, Kind: id.Kind, Namespace: id.Namespace, Name: id.Name, Container: container.Name, Replicas: 2,
	}, Health: []declarativerelease.HealthProbe{{Type: "deployment", Name: id.Name}, {Type: "leader-lease", Name: "elected-lease"}}}
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: id.Namespace, Name: id.Name, UID: "deployment-test", ResourceVersion: "11", Generation: 1},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To[int32](2), Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{container}}}}}
	newPod := func(name string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: id.Namespace, UID: "pod-test", ResourceVersion: "12", Labels: labels},
			Spec: d.Spec.Template.Spec, Status: corev1.PodStatus{Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: container.Name, Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now().Add(-time.Minute))}}}}}}
	}
	pod, standby := newPod("elected-primary"), newPod("elected-standby")
	standby.UID = "standby-test"
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "elected-lease", Namespace: id.Namespace, UID: "82a3766c-4a9e-4331-affe-941e79061dac", ResourceVersion: "13"},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &pod.Name, LeaseDurationSeconds: ptr.To[int32](15), LeaseTransitions: ptr.To[int32](1),
			AcquireTime: ptr.To(metav1.NewMicroTime(time.Now().Add(-30 * time.Second))), RenewTime: ptr.To(metav1.NewMicroTime(time.Now().Add(-time.Second)))}}
	return release, id, d, pod, standby, lease
}

func TestRegistryRehomeLeaderPreservesSealedContract(t *testing.T) {
	release, id, _, _, _, _ := leaderRehomeFixture(t)
	key := Key{Component: release.ComponentID, Group: "global"}
	baseline := RegistryRehomeBaseline{Key: key, Workload: id}
	if _, _, err := registryRehomeServingProbes(release, key, id); err != nil {
		t.Fatal(err)
	}
	if err := checkRegistryRehomeSuccessorRelease(baseline, release, release); err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*declarativerelease.PlanRelease){
		func(r *declarativerelease.PlanRelease) { r.Health = r.Health[:1] },
		func(r *declarativerelease.PlanRelease) { r.Health[1].Name = "different-lease" },
		func(r *declarativerelease.PlanRelease) { r.Health[1].Host = "other" },
		func(r *declarativerelease.PlanRelease) { r.Workload.Replicas++ },
	} {
		changed := release
		changed.Health = append([]declarativerelease.HealthProbe(nil), release.Health...)
		mutate(&changed)
		if verifyRegistryRehomeLeaderPair(release, changed) == nil || checkRegistryRehomeSuccessorRelease(baseline, release, changed) == nil {
			t.Fatalf("accepted changed rollback or successor health: %+v", changed)
		}
	}
}

func TestRegistryRehomeLeaderRejectsStaleOrForeignHolder(t *testing.T) {
	for _, mode := range []string{"valid", "old replica", "unready holder", "recreated lease", "expired", "future renewal", "older than container", "leadership changed during read", "wrong sealed name", "public route mixed in"} {
		t.Run(mode, func(t *testing.T) {
			release, id, deployment, pod, standby, lease := leaderRehomeFixture(t)
			route := RegistryRehomeRoute{LeaderLease: RegistryRehomeLeaderLease{lease.Name, string(lease.UID)}}
			now := time.Now().UTC()
			placement := rehomePlacement{Deployment: recoveryRef(deployment), Generation: deployment.Generation,
				Pods: []NativeServingPod{{UID: string(pod.UID), ResourceVersion: pod.ResourceVersion}, {UID: string(standby.UID), ResourceVersion: standby.ResourceVersion}}}
			switch mode {
			case "old replica":
				lease.Spec.HolderIdentity = ptr.To("departed-pod")
			case "unready holder":
				pod.Status.ContainerStatuses[0].Ready = false
			case "recreated lease":
				lease.UID = "different-lease"
			case "expired":
				lease.Spec.RenewTime = ptr.To(metav1.NewMicroTime(now.Add(-16 * time.Second)))
			case "future renewal":
				lease.Spec.RenewTime = ptr.To(metav1.NewMicroTime(now.Add(5 * time.Second)))
			case "older than container":
				pod.Status.ContainerStatuses[0].State.Running.StartedAt = metav1.NewTime(now)
			case "wrong sealed name":
				route.LeaderLease.Name = "other-lease"
			case "public route mixed in":
				route.Service = "other-service"
			}
			client := fake.NewSimpleClientset(deployment, pod, standby, lease)
			var reads int
			client.PrependReactor("get", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				reads++
				if mode == "leadership changed during read" && reads == 2 {
					after := lease.DeepCopy()
					after.Spec.HolderIdentity = &standby.Name
					after.Spec.LeaseTransitions = ptr.To[int32](2)
					return true, after, nil
				}
				return false, nil, nil
			})
			out := registryRehomeHealthEvidence{Route: route}
			key := Key{Component: release.ComponentID, Group: "global"}
			err := readRegistryRehomeServingHealth(t.Context(), client, release, key, id, placement, "", rejectLeaderHTTP(t), &out, now)
			if mode == "valid" {
				if err != nil || reads != 2 || out.Leader == nil || out.Leader.HolderPod.UID != string(pod.UID) || out.Dependency.State != HealthHealthy {
					t.Fatalf("expected exact ready leader: %+v %v (reads=%d)", out, err, reads)
				}
			} else if err == nil {
				t.Fatal("unsafe leader evidence was accepted")
			}
			for _, action := range client.Actions() {
				if action.GetVerb() != "get" && action.GetVerb() != "list" {
					t.Fatalf("serving observation attempted a provider write: %v", action)
				}
			}
		})
	}
}

func rejectLeaderHTTP(t *testing.T) registryRehomeHTTPReader {
	t.Helper()
	return func(context.Context, string, string, string, string) (string, error) {
		t.Error("leader-elected workload invoked an HTTP probe")
		return "", errors.New("unexpected HTTP")
	}
}

func TestRegistryRehomeKubernetesLeaderLeaseAtProvider(t *testing.T) {
	cfg, _ := kubeadmission.Start(t)
	ctx := t.Context()
	client := admissionClient(t, cfg, "")
	release, id, deployment, first, second, lease := leaderRehomeFixture(t)
	createAdmissionTestNamespace(t, ctx, client, id.Namespace)
	deployment.ObjectMeta = metav1.ObjectMeta{Name: id.Name, Namespace: id.Namespace}
	d, err := client.AppsV1().Deployments(id.Namespace).Create(ctx, deployment, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	placement := rehomePlacement{Deployment: recoveryRef(d), Generation: d.Generation}
	for _, pod := range []*corev1.Pod{first, second} {
		pods := client.CoreV1().Pods(id.Namespace)
		pod.UID, pod.ResourceVersion = "", ""
		staged, err := pods.Create(ctx, pod, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		staged.Status = pod.Status
		live, err := pods.UpdateStatus(ctx, staged, metav1.UpdateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		placement.Pods = append(placement.Pods, NativeServingPod{UID: string(live.UID), ResourceVersion: live.ResourceVersion})
	}
	leases := client.CoordinationV1().Leases(id.Namespace)
	lease.UID, lease.ResourceVersion = "", ""
	pinned, err := leases.Create(ctx, lease, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	route := RegistryRehomeRoute{LeaderLease: RegistryRehomeLeaderLease{pinned.Name, string(pinned.UID)}}
	key := Key{Component: release.ComponentID, Group: "global"}
	observe := func() (RegistryRehomeServingObservation, error) {
		out := RegistryRehomeServingObservation{Cutover: RegistryRehomeCutoverReadback{
			Baseline:  RegistryRehomeBaseline{Key: key, Workload: id},
			Placement: RegistryRehomePendingObservation{ProviderReadback: placement},
		}, registryRehomeHealthEvidence: registryRehomeHealthEvidence{Route: route}}
		now := time.Now().UTC()
		out.StartedAt = now.Format(time.RFC3339Nano)
		if err := readRegistryRehomeServingHealth(ctx, client, release, key, id, placement, "", rejectLeaderHTTP(t), &out.registryRehomeHealthEvidence, now); err != nil {
			return out, err
		}
		out.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
		return out, out.seal()
	}
	original, err := observe()
	if err != nil || original.Leader.HolderPod.UID != placement.Pods[0].UID {
		t.Fatalf("cannot observe exact leader: %+v %v", original, err)
	}
	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	unchanged, err := observe()
	if err != nil || VerifyRetainedRegistryRehomeServing(raw, original.EvidenceDigest, unchanged) == nil {
		t.Fatalf("unchanged renewal was not rejected: %v", err)
	}
	pinned.Spec.RenewTime = ptr.To(metav1.NewMicroTime(time.Now().UTC()))
	pinned, err = leases.Update(ctx, pinned, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	later, err := observe()
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyRetainedRegistryRehomeServing(raw, original.EvidenceDigest, later); err != nil {
		t.Fatalf("expected another distinct renewal from the same leader: %v", err)
	}
	pinned.Spec.HolderIdentity = ptr.To("old-pod")
	if _, err := leases.Update(ctx, pinned, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := observe(); err == nil {
		t.Fatal("accepted an old leader after both new Pods were ready")
	}
}
