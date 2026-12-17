package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/testkit"
	corev1 "k8s.io/api/core/v1"
)

func transferBindingFixture() *transferDatabase {
	return &transferDatabase{src: "source", dst: "target", state: &coldPostgresState{
		SourceName: "catalog", TargetName: "catalog", ServiceID: "service", SourceUID: "cluster", SourcePVC: "catalog-1", SourcePVCUID: "old",
		PrimaryPVCUID: "new", SourcePV: "disk", TargetClass: "local", TargetSize: "5Gi", TransferVolume: &transferVolume{UID: "physical", Policy: "Delete", Serial: "1"},
	}}
}

// Exercise the Kubernetes binding sequence, including interruption on each
// side of the one-way Released transition. No path may create a second disk,
// clear a claimRef, or delete a PVC while its PV still uses Delete.
func TestProjectTransferRetainsExclusiveBinding(t *testing.T) {
	for _, tc := range []struct {
		name             string
		phase            string
		failure          string
		deletes, patches int
	}{
		{"from bound", "Bound", "", 1, 1},
		{"resume released", "Released", "", 0, 1},
		{"resume bound destination", "complete", "", 0, 0},
		{"volume replaced", "Bound", "pv uid", 0, 0},
		{"old claim replaced", "Bound", "old uid", 0, 0},
		{"new claim replaced", "Bound", "new uid", 0, 0},
		{"claim deleting", "Bound", "deleting", 0, 0},
		{"unprotected", "Bound", "policy", 0, 0},
		{"new binding points elsewhere", "Bound", "other disk", 0, 0},
		{"lost operation lease", "Bound", "lease", 0, 0},
		{"lost lease after release", "Released", "lease", 0, 0},
		{"misbound volume", "Bound", "foreign", 0, 0},
		{"claimed concurrently", "complete", "new uid", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := transferBindingFixture()
			old, next := m.sourceRef(), m.targetRef()
			phase := tc.phase
			var deletes, patches int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				write := func(v any) {
					if err := json.NewEncoder(w).Encode(v); err != nil {
						t.Error(err)
					}
				}
				switch {
				case r.Method == "GET" && r.URL.Path == transferPVPath(m.state):
					pv := corev1.PersistentVolume{}
					pv.Name, pv.UID, pv.ResourceVersion = "disk", "physical", "5"
					pv.Spec.ClaimRef, pv.Spec.PersistentVolumeReclaimPolicy, pv.Spec.StorageClassName = &old, "Retain", "local"
					pv.Status.Phase = corev1.PersistentVolumePhase(phase)
					if phase == "complete" {
						pv.Spec.ClaimRef = &next
						pv.Status.Phase = corev1.VolumeBound
					}
					switch tc.failure {
					case "pv uid":
						pv.UID = "replacement"
					case "policy":
						pv.Spec.PersistentVolumeReclaimPolicy = "Delete"
					case "foreign":
						pv.Spec.ClaimRef = &corev1.ObjectReference{UID: "other"}
					}
					write(pv)
				case r.Method == "GET" && (r.URL.Path == transferClaimPath(old) || r.URL.Path == transferClaimPath(next)):
					uid, vol, state := string(old.UID), "disk", "Bound"
					meta := map[string]any{"resourceVersion": "9"}
					if r.URL.Path == transferClaimPath(next) {
						uid = string(next.UID)
						if phase != "complete" {
							state = "Pending"
						}
						if tc.failure == "new uid" {
							uid = "other"
						}
						if tc.failure == "other disk" {
							vol = "elsewhere"
						}
						if tc.failure == "deleting" {
							meta["deletionTimestamp"] = "2026-01-01T01:01:01Z"
						}
					} else {
						if phase != "Bound" {
							http.NotFound(w, r)
							return
						}
						if tc.failure == "old uid" {
							uid = "other"
						}
					}
					meta["uid"] = uid
					write(map[string]any{"metadata": meta, "spec": map[string]any{"volumeName": vol}, "status": map[string]any{"phase": state}})
				case r.Method == "GET" && (r.URL.Path == "/api/v1/namespaces/source/pods" || r.URL.Path == "/apis/batch/v1/namespaces/source/jobs"):
					write(map[string]any{"items": []any{}})
				case r.Method == "DELETE" && r.URL.Path == transferClaimPath(old):
					deletes++
					var request struct {
						Preconditions struct{ UID, ResourceVersion string }
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Preconditions.UID != "old" || request.Preconditions.ResourceVersion != "9" || phase != "Bound" {
						t.Errorf("unguarded deletion %+v", request)
					}
					phase = "Released"
					write(map[string]any{})
				case r.Method == "PATCH" && r.URL.Path == transferPVPath(m.state):
					patches++
					var diff []struct {
						Op, Path string
						Value    json.RawMessage
					}
					if err := json.NewDecoder(r.Body).Decode(&diff); err != nil || len(diff) != 5 || phase != "Released" {
						t.Error("unexpected replace sequence")
						w.WriteHeader(409)
						return
					}
					want := []string{"/metadata/uid", "/metadata/resourceVersion", "/spec/persistentVolumeReclaimPolicy", "/spec/claimRef/uid"}
					for i, k := range want {
						if diff[i].Op != "test" || diff[i].Path != k {
							t.Errorf("missing %s precondition", k)
						}
					}
					var dest corev1.ObjectReference
					if diff[4].Op != "replace" || diff[4].Path != "/spec/claimRef" || json.Unmarshal(diff[4].Value, &dest) != nil || !transferRefMatches(&dest, next) {
						t.Errorf("invalid destination %+v", dest)
					}
					phase = "complete"
					write(map[string]any{})
				default:
					t.Errorf("unexpected API action %s %s", r.Method, r.URL.Path)
					http.Error(w, "unexpected", 403)
				}
			}))
			defer server.Close()
			c := &kubeClient{baseURL: server.URL, client: server.Client()}
			guard := func() error {
				if tc.failure == "lease" {
					return fmt.Errorf("lease lost")
				}
				return nil
			}
			err := m.handoffPV(t.Context(), c, old, next, guard)
			testkit.Requiref(t, (err != nil) == (tc.failure != "") && deletes == tc.deletes && patches == tc.patches, "got error=%v deletes=%d patches=%d", err, deletes, patches)
		})
	}
}

func TestProjectTransferClaimAlwaysPrebound(t *testing.T) {
	m := transferBindingFixture()
	for _, r := range []corev1.ObjectReference{m.sourceRef(), m.targetRef()} {
		t.Run(r.Namespace, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				var pvc corev1.PersistentVolumeClaim
				if req.Method != "POST" || req.URL.Path != "/api/v1/namespaces/"+r.Namespace+"/persistentvolumeclaims" || json.NewDecoder(req.Body).Decode(&pvc) != nil {
					t.Error("unexpected request")
				}
				if pvc.Name != r.Name || pvc.Namespace != r.Namespace || pvc.Spec.VolumeName != "disk" || pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "local" || pvc.Spec.DataSource != nil || pvc.Spec.DataSourceRef != nil {
					t.Error("claim could provision a replacement volume")
				}
				if (pvc.Labels["cnpg.io/cluster"] != "") != (r.Namespace == m.src) {
					t.Error("target exposed to CNPG before verification")
				}
				fmt.Fprint(w, "{}")
			}))
			defer server.Close()
			c := &kubeClient{baseURL: server.URL, client: server.Client()}
			testkit.NoErr(t, m.createPinnedClaim(t.Context(), c, r, r.Namespace == m.src))
		})
	}
}
