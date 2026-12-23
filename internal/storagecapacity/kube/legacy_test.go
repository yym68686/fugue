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
	for _, tc := range []string{"exact", "wrong-pvc", "reverse", "other-node", "disk-pressure", "class", "owner", "delete", "writer", "readonly-other", "interrupted", "writable-helper", "attachment", "partial", "alias", "partial-volumes", "missing-pv", "duplicate-name", "unversioned", "missing", "wrong-owner", "wrong-project", "dedicated", "dedicated-replaced", "dedicated-unowned", "dedicated-controller", "dedicated-running", "database", "database-active", "database-image", "database-service", "database-extra-storage", "database-owner", "database-id", "database-empty", "database-drift", "database-no-pin", "database-handoff", "database-writer"} {
		t.Run(tc, func(t *testing.T) {
			app, class := app, class
			if strings.HasPrefix(tc, "database") {
				class = sc.PostgresLegacyClass
			}
			if strings.HasPrefix(tc, "dedicated") {
				class = model.AppStorageClassFugueWorkspaceRWO
				app.Spec.PersistentStorage = &model.AppPersistentStorageSpec{StorageSize: "1Gi", StorageClassName: class}
			}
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
			if strings.HasPrefix(tc, "dedicated") {
				pvc.Name = runtime.PersistentStoragePVCName(app, *app.Spec.PersistentStorage)
				pv.Spec.ClaimRef.Name = pvc.Name
				pvc.Labels[runtime.FugueLabelOwnerAppID] = app.ID
				controller := tc == "dedicated-controller"
				if tc != "dedicated-unowned" {
					pvc.OwnerReferences = []metav1.OwnerReference{{Name: runtime.ManagedAppResourceName(app), Kind: runtime.ManagedAppKind, APIVersion: runtime.ManagedAppAPIVersion, UID: "ma", Controller: &controller}}
				}
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			}
			var svc model.BackingService
			if strings.HasPrefix(tc, "database") {
				pg := &model.AppPostgresSpec{ServiceName: "database", StorageClassName: class, StorageSize: "1Gi", Image: "registry.example/pg@sha256:" + strings.Repeat("a", 64), Instances: 1, Suspended: true}
				svc = model.BackingService{ID: "svc", TenantID: app.TenantID, ProjectID: app.ProjectID, Spec: model.BackingServiceSpec{Postgres: pg}}
				pvc.Name = "database-1"
				pv.Spec.ClaimRef.Name = pvc.Name
				pvc.Labels = map[string]string{"cnpg.io/cluster": "database", "cnpg.io/instanceName": pvc.Name, "cnpg.io/pvcRole": "PG_DATA", "cnpg.io/instanceRole": "primary"}
				controller := true
				pvc.OwnerReferences = []metav1.OwnerReference{{UID: "cluster-uid", Name: "database", APIVersion: runtime.CloudNativePGAPIVersion, Kind: runtime.CloudNativePGClusterKind, Controller: &controller}}
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			}
			switch tc {
			case "database-writer":
				pods.Items = []corev1.Pod{{Spec: corev1.PodSpec{Volumes: []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name}}}}}}}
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
				case *postgresOwner:
					x.Metadata = metav1.ObjectMeta{Name: "database", Namespace: ns, UID: "cluster-uid", Labels: map[string]string{runtime.FugueLabelBackingServiceID: svc.ID, runtime.FugueLabelProjectID: app.ProjectID, runtime.FugueLabelTenantID: app.TenantID}, Annotations: map[string]string{runtime.CloudNativePGHibernationAnno: runtime.CloudNativePGHibernationOn}}
					x.Spec.Storage.Class, x.Spec.Storage.Size = class, "1Gi"
					x.Spec.Instances, x.Spec.Image = 1, svc.Spec.Postgres.Image
					x.Status.Primary, x.Status.SystemID = pvc.Name, "1234567890987654321"
					if tc == "database-empty" || tc == "database-no-pin" {
						x.Status.SystemID = ""
					}
					if tc == "database-drift" {
						x.Status.SystemID = "1234567890987654322"
					}
					x.Status.Conditions = []metav1.Condition{{Type: runtime.CloudNativePGHibernationAnno, Status: metav1.ConditionTrue}}
					switch tc {
					case "database-id":
						x.Status.SystemID = "0"
					case "database-owner":
						x.Metadata.UID = "different"
					case "database-active":
						x.Status.Ready = 1
					case "database-image":
						x.Spec.Image = "other"
					case "database-extra-storage":
						x.Spec.WAL = struct{}{}
					}
				case *corev1.Service:
					x.ObjectMeta = metav1.ObjectMeta{Name: "database", Namespace: ns, UID: "stable", Labels: map[string]string{runtime.FugueLabelBackingServiceID: svc.ID}}
					x.Spec.Selector = map[string]string{"cnpg.io/cluster": "database", "cnpg.io/instanceRole": "primary"}
					if tc == "database-service" {
						x.Spec.Selector["cnpg.io/cluster"] = "unrelated"
					}
					if tc == "database-handoff" {
						x.Spec.Selector["cnpg.io/cluster"] = sc.PostgresTarget("op")
					}
				case *runtime.ManagedAppObject:
					*x = runtime.ManagedAppObject{Metadata: runtime.ManagedAppMeta{Name: runtime.ManagedAppResourceName(app), Namespace: ns, UID: "ma"}, Spec: runtime.ManagedAppSpec{AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, AppSpec: app.Spec}}
					if tc == "dedicated-replaced" {
						x.Metadata.UID = "new"
					}
					if tc == "dedicated-running" {
						x.Spec.AppSpec.Replicas = 1
					}
				case *corev1.PersistentVolumeClaim:
					*x = pvc
				case *corev1.PersistentVolume:
					t.Fatal("a second GET would race CSI finalizer updates")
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
					switch tc {
					case "partial-volumes":
						x.Continue = "next-page"
					case "missing-pv":
						x.Items = nil
					case "unversioned":
						x.Items[0].ResourceVersion = ""
					case "duplicate-name":
						x.Items = append(x.Items, pv)
					case "alias":
						v := pv
						v.Name = "alias-pv"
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
			if svc.ID != "" {
				id := "1234567890987654321"
				if tc == "database-no-pin" {
					id = ""
				}
				got, blocked := InspectPostgres(t.Context(), get, svc, id, "helper", "op")
				if tc == "database" || tc == "database-empty" || tc == "database-handoff" {
					if blocked != nil || !got.Retained().Valid() || got.SystemID != id || got.Valid() || got.EndpointUID != "stable" || got.OwnerUID != "cluster-uid" {
						t.Fatalf("unverified PG handoff: %v", blocked)
					}
					if tc == "database-handoff" {
						if _, b := InspectPostgres(t.Context(), get, svc, id, "", ""); b == nil {
							t.Fatal("previous handoff accepted as a new migration")
						}
					}
				} else if blocked == nil {
					t.Fatal("accepted unsafe primary")
				}
				return
			}
			got, blocked := InspectLegacy(t.Context(), get, app, "helper", "op")
			if tc == "dedicated" {
				if blocked != nil || got.OwnerUID != "ma" || got.Valid() || !got.Retained().Valid() {
					t.Fatalf("wrong protection state %+v %v", got, blocked)
				}
			} else if tc == "exact" || tc == "interrupted" {
				if blocked != nil || !got.Valid() {
					t.Fatalf("rejected valid source %+v %v", got, blocked)
				}
			} else if blocked == nil {
				t.Fatal("accepted incomplete or conflicting source")
			}
		})
	}
}
