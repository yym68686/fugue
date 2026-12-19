package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestAccountStorageLocationAndClaimAdmission(t *testing.T) {
	c := sc.AccountChange{Node: "worker", NodeUID: "uid", Tenant: "workspace"}
	sched := runtime.SchedulingForRuntime(model.Runtime{Type: model.RuntimeTypeManagedShared})
	node := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker", UID: "uid", Labels: map[string]string{
		corev1.LabelHostname: "worker", runtime.SharedPoolLabelKey: runtime.SharedPoolLabelValue,
	}}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
	retain, wait := corev1.PersistentVolumeReclaimRetain, storagev1.VolumeBindingWaitForFirstConsumer
	class := storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: sc.AccountClass, Annotations: map[string]string{
		"cas.openebs.io/config": "- name: StorageType\n  value: hostpath\n- name: BasePath\n  value: " + sc.NodeRoot,
	}}, ReclaimPolicy: &retain, VolumeBindingMode: &wait, Provisioner: "openebs.io/local"}
	deny := false
	calls := 0
	ns := runtime.NamespaceForTenant(c.Tenant)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.RequestURI() {
		case "GET /api/v1/namespaces/" + ns:
			json.NewEncoder(w).Encode(corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
		case "GET /api/v1/nodes/worker":
			json.NewEncoder(w).Encode(node)
		case "GET /apis/storage.k8s.io/v1/storageclasses/" + sc.AccountClass:
			json.NewEncoder(w).Encode(class)
		case "POST /api/v1/namespaces/" + ns + "/persistentvolumeclaims?dryRun=All":
			calls++
			if deny {
				http.Error(w, "exceeded namespace quota", 403)
				return
			}
			var pvc corev1.PersistentVolumeClaim
			if err := json.NewDecoder(r.Body).Decode(&pvc); err != nil || pvc.Spec.Resources.Requests.Storage().CmpInt64(1<<20) != 0 {
				t.Error("expected a 1Mi claim")
			}
			json.NewEncoder(w).Encode(pvc)
		default:
			t.Errorf("unexpected cluster operation %s", r.URL)
			w.WriteHeader(400)
		}
	}))
	defer srv.Close()
	client := clusterNodeClient{client: srv.Client(), baseURL: srv.URL}
	verify := func(want string) {
		t.Helper()
		err := client.verifyAccountLocation(t.Context(), c, sched, false)
		if err == nil && want == "" {
			return
		}
		var b *sc.Blocker
		if !errors.As(err, &b) || b.Code != want {
			t.Fatalf("expected %s, got %v", want, err)
		}
	}
	verify("")
	deny = true
	verify("storage_pvc_forbidden")
	c.Previous = 60
	verify("")
	node.Spec.Unschedulable = true
	verify("storage_account_placement_unavailable")
	node.Spec.Unschedulable = false
	node.Spec.Taints = []corev1.Taint{{Key: "dedicated", Effect: corev1.TaintEffectNoExecute}}
	verify("storage_account_placement_unavailable")
	node.Spec.Taints = nil
	node.UID = "replaced"
	verify("storage_account_placement_unavailable")
	node.UID = "uid"
	class.Annotations["cas.openebs.io/config"] += "\n- name: EXT4Quota\n  enabled: 'true'"
	verify("storage_account_unavailable")
	if calls != 2 {
		t.Fatalf("got %d claim probes", calls)
	}
}
