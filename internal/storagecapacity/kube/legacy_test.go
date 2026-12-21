package kube

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLegacySourceRequiresIndependentEvidence(t *testing.T) {
	class := "source-local"
	app := model.App{ID: "app-test", TenantID: "tenant-test", ProjectID: "project-test", Spec: model.AppSpec{RuntimeID: "runtime", PersistentStorage: &model.AppPersistentStorageSpec{Mode: "movable_rwo", ClaimName: "data", StorageSize: "1Gi", StorageClassName: class}}}
	ns := runtime.NamespaceForTenant(app.TenantID)
	capacity := corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}
	modes := []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}
	for _, tc := range []string{"exact", "wrong-pvc", "reverse", "other-node", "disk-pressure", "class", "owner", "delete", "writer", "readonly-other", "interrupted", "writable-helper", "attachment", "partial", "alias", "missing", "wrong-owner", "wrong-project"} {
		t.Run(tc, func(t *testing.T) {
			pvc := corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "data", UID: "pvc-uid", Labels: map[string]string{runtime.FugueLabelAppID: app.ID, runtime.FugueLabelTenantID: app.TenantID, runtime.FugueLabelProjectID: app.ProjectID}},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "legacy", StorageClassName: &class, AccessModes: modes, Resources: corev1.VolumeResourceRequirements{Requests: capacity}},
				Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, Capacity: capacity},
			}
			pv := corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "legacy", UID: "pv-uid", ResourceVersion: "3"},
				Spec: corev1.PersistentVolumeSpec{StorageClassName: class, Capacity: capacity, AccessModes: modes,
					ClaimRef: &corev1.ObjectReference{Name: pvc.Name, Namespace: ns, UID: pvc.UID}, PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
					PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "local.csi.openebs.io", VolumeHandle: "handle", FSType: "ext4"}},
					NodeAffinity:           &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"host"}}}}}}}},
				Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound}}
			node := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "host", UID: "node-uid", Labels: map[string]string{corev1.LabelHostname: "host"}}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
			pods := corev1.PodList{Items: []corev1.Pod{}}
			ats := storagev1.VolumeAttachmentList{Items: []storagev1.VolumeAttachment{}}
			mode, retain := storagev1.VolumeBindingWaitForFirstConsumer, corev1.PersistentVolumeReclaimRetain
			dst := storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: sc.NodeElasticClass, Annotations: map[string]string{"cas.openebs.io/config": "- name: StorageType\n  value: hostpath\n- name: BasePath\n  value: " + sc.NodeRoot}}, Provisioner: "openebs.io/local", VolumeBindingMode: &mode, ReclaimPolicy: &retain}
			switch tc {
			case "wrong-pvc":
				pvc.Spec.VolumeName = "changed"
			case "reverse":
				pv.Spec.ClaimRef.UID = "previous"
			case "other-node":
				node.Labels[corev1.LabelHostname] = "somewhere-else"
			case "disk-pressure":
				node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{Type: corev1.NodeDiskPressure, Status: corev1.ConditionTrue})
			case "class":
				dst.Provisioner = "driver.longhorn.io"
			case "owner":
				pvc.OwnerReferences = []metav1.OwnerReference{{UID: "auto-delete"}}
			case "delete":
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			case "writer", "readonly-other", "interrupted", "writable-helper":
				pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "helper", Labels: map[string]string{"fugue.pro/capacity-operation": "op"}}}
				if tc == "writer" || tc == "readonly-other" {
					pod.Name = "other"
				}
				pod.Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name, ReadOnly: tc == "interrupted" || tc == "readonly-other"}}}}
				pods.Items = append(pods.Items, pod)
			case "attachment":
				ats.Items = []storagev1.VolumeAttachment{{Spec: storagev1.VolumeAttachmentSpec{Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv.Name}}}}
			case "partial":
				pods.Continue = "next-page"
			case "wrong-project":
				pvc.Labels[runtime.FugueLabelProjectID] = "other"
			case "wrong-owner":
				pvc.Labels[runtime.FugueLabelAppID] = "other"
			}
			get := func(_ context.Context, path string, out any) error {
				if tc == "missing" {
					return fmt.Errorf("not found")
				}
				switch x := out.(type) {
				case *corev1.PersistentVolumeClaim:
					*x = pvc
				case *corev1.PersistentVolume:
					*x = pv
				case *corev1.Node:
					*x = node
				case *corev1.PodList:
					*x = pods
				case *storagev1.VolumeAttachmentList:
					*x = ats
				case *storagev1.StorageClass:
					*x = dst
				case *corev1.PersistentVolumeList:
					x.Items = []corev1.PersistentVolume{pv}
					if tc == "alias" {
						v := pv
						v.UID = "duplicate"
						x.Items = append(x.Items, v)
					}
				default:
					t.Fatalf("unexpected read %s", path)
				}
				if strings.Contains(path, "..") {
					t.Fatal("invalid path")
				}
				return nil
			}
			got, blocked := InspectLegacy(t.Context(), get, app, "helper", "op")
			if tc == "exact" || tc == "interrupted" {
				if blocked != nil || !got.Valid() {
					t.Fatalf("rejected valid source %+v %v", got, blocked)
				}
			} else if blocked == nil {
				t.Fatal("accepted incomplete or conflicting source")
			}
		})
	}
}
