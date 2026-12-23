package controller

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/testkit"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestStorageCapacityProvisionRestartAndStoppedReplacement(t *testing.T) {
	// The real ledger and operation queue run against separate test databases.
	// This Kubernetes API fixture simulates WFFC only after a pinned, read-only
	// consumer, and supplies matching evidence from the authorized node.
	ctx := t.Context()
	fixture := t.TempDir()
	s := newStoreTestDatabase(t, fixture)
	db := openStoreTestSQL(t, fixture)
	tenant := testkit.Must(s.CreateTenant("pilot"))(t)
	project := testkit.Must(s.CreateProject(tenant.ID, "volumes", ""))(t)
	testkit.Must(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{StorageGibibytes: 100, MemoryMebibytes: 4096, CPUMilliCores: 2000}))(t)
	testkit.Must(s.TopUpTenantBilling(tenant.ID, 5000, "storage fixture"))(t)
	node := storageFixtureNode("storage-ready")
	node.Metadata.UID = "n-uid"
	u := model.NodeUpdater{ID: "capacity-observer", Status: model.NodeUpdaterStatusActive, ClusterNodeName: node.Metadata.Name, RuntimeID: model.DefaultManagedRuntimeID}
	_, err := db.Exec(`INSERT INTO fugue_node_updaters(id,runtime_id,cluster_node_name,status,token_prefix,token_hash,created_at,updated_at) VALUES($1,$2,$3,$4,'fixture','fixture',now(),now())`, u.ID, u.RuntimeID, u.ClusterNodeName, u.Status)
	if err != nil {
		t.Fatal(err)
	}
	p := sc.Policy{Tenant: tenant.ID, Runtime: u.RuntimeID, Node: u.ClusterNodeName, NodeUID: node.Metadata.UID, Updater: u.ID, FS: "fs", VG: "vg", Elastic: 60 << 30, Logical: 120 << 30, Inodes: 100, MaxVolumes: 4, Enabled: true, DefaultElastic: true, AllowReplacement: true}
	testkit.Must(s.ConfigureStoragePool(ctx, p))(t)
	obs := sc.Observation{FS: p.FS, VG: p.VG, NodeUID: p.NodeUID, Device: p.Elastic, FSTotal: p.Elastic, Free: 45 << 30, TotalInodes: 1000, FreeInodes: 900, VGFree: 80 << 30, VGTotal: 200 << 30, Extent: 4 << 20, At: time.Now(), Quota: true, Thick: true, Complete: true, Volumes: []sc.Volume{}}
	if err := s.ReportStoragePool(ctx, u, obs); err != nil {
		t.Fatal(err)
	}
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/volume:v1", RuntimeID: p.Runtime, Replicas: 1, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageSize: "20Gi", Mounts: []model.AppPersistentStorageMount{{Kind: "directory", Path: "/data"}}}}))(t)
	ns := runtime.NamespaceForTenant(tenant.ID)
	claims := map[string]*corev1.PersistentVolumeClaim{}
	volumes := map[string]*corev1.PersistentVolume{}
	helpers := map[string]*corev1.Pod{}
	var writes, copies int
	var mounted bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uri, name := r.URL.Path, path.Base(r.URL.Path)
		reply := func(v any) {
			if err := json.NewEncoder(w).Encode(v); err != nil {
				t.Error(err)
			}
		}
		missing := func() { http.NotFound(w, r) }
		switch {
		case uri == "/api/v1/nodes/"+p.Node:
			reply(node)
		case strings.Contains(uri, "/storageclasses/"):
			mode, retain := storagev1.VolumeBindingWaitForFirstConsumer, corev1.PersistentVolumeReclaimRetain
			class := storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: name}, VolumeBindingMode: &mode, ReclaimPolicy: &retain, Provisioner: "local.csi.openebs.io", Parameters: map[string]string{"storage": "lvm", "thinProvision": "no"}}
			if name == sc.ElasticClass {
				class.Provisioner = "openebs.io/local"
				class.Annotations = map[string]string{"cas.openebs.io/config": `- name: StorageType
  value: hostpath
- name: BasePath
  value: /var/lib/fugue/pools/elastic/volumes
- name: EXT4Quota
  enabled: "true"
  data: {softLimitGrace: "0%", hardLimitGrace: "0%"}`}
			}
			reply(class)
		case name == "persistentvolumeclaims" && r.Method == "POST":
			var claim corev1.PersistentVolumeClaim
			if err := json.NewDecoder(r.Body).Decode(&claim); err != nil {
				t.Error(err)
				return
			}
			writes++
			if claims[claim.Name] != nil || claim.Spec.Resources.Requests.Storage().Value() != 20<<30 {
				t.Error("duplicate or incorrectly sized claim")
			}
			claim.UID = types.UID(fmt.Sprintf("claim-%d", writes))
			claims[claim.Name] = &claim
			reply(claim)
		case strings.Contains(uri, "/persistentvolumeclaims/"):
			if claim := claims[name]; claim != nil {
				reply(claim)
			} else {
				missing()
			}
		case strings.Contains(uri, "/persistentvolumes/"):
			if pv := volumes[name]; pv != nil {
				reply(pv)
			} else {
				missing()
			}
		case name == "pods" && r.Method == "POST":
			var pod corev1.Pod
			if err := json.NewDecoder(r.Body).Decode(&pod); err != nil {
				t.Error(err)
				return
			}
			if pod.Spec.NodeSelector[kubeHostnameLabelKey] != p.Node || pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
				t.Error("unsafe helper scheduling or credentials")
			}
			pod.UID = types.UID("helper-" + pod.Name)
			pod.Spec.NodeName = p.Node
			pod.Status.Phase = corev1.PodSucceeded
			pods := pod.Spec.Volumes
			if len(pods) == 1 {
				pvc := pods[0].PersistentVolumeClaim
				if !pvc.ReadOnly || !pod.Spec.Containers[0].VolumeMounts[0].ReadOnly {
					t.Error("write before quota confirmation")
				}
				claim := claims[pvc.ClaimName]
				claim.Spec.VolumeName = "pvc-" + string(claim.UID)
				claim.Status.Phase = corev1.ClaimBound
				claim.Status.Capacity = claim.Spec.Resources.Requests
				claim.Annotations = map[string]string{pvcSelectedNodeAnnotation: p.Node}
				pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: claim.Spec.VolumeName, UID: types.UID("pv-" + string(claim.UID))}}
				pv.Status.Phase = corev1.VolumeBound
				pv.Spec.StorageClassName = *claim.Spec.StorageClassName
				pv.Spec.Capacity = claim.Status.Capacity
				pv.Spec.ClaimRef = &corev1.ObjectReference{Name: claim.Name, UID: claim.UID, Namespace: ns}
				pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
				pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: kubeHostnameLabelKey, Operator: corev1.NodeSelectorOpIn, Values: []string{p.Node}}}}}}}
				used, inodes := int64(8192), int64(2)
				v := sc.Volume{PVC: string(claim.UID), Backend: "backend-" + string(claim.UID), Limit: 20 << 30}
				if pv.Spec.StorageClassName == sc.ElasticClass {
					if pod.Spec.HostUsers == nil || *pod.Spec.HostUsers {
						t.Error("project volume missing isolated user namespace")
					}
					pv.Spec.Local = &corev1.LocalVolumeSource{Path: "/var/lib/fugue/pools/elastic/volumes/" + pv.Name}
					v.Kind, v.Used, v.InodesUsed, v.Project, v.InodeLimit = sc.Project, &used, &inodes, 1001, p.Inodes
				} else {
					pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: "local.csi.openebs.io", VolumeHandle: pv.Name}
					v.Kind, v.Allocated = sc.Thick, v.Limit
					obs.VGFree -= v.Allocated
				}
				volumes[pv.Name] = pv
				obs.Volumes = append(obs.Volumes, v)
				obs.At = time.Now()
				if err := s.ReportStoragePool(ctx, u, obs); err != nil {
					t.Error(err)
				}
			} else {
				copies++
				if !pods[0].PersistentVolumeClaim.ReadOnly || pods[0].PersistentVolumeClaim.ClaimName == pods[1].PersistentVolumeClaim.ClaimName || pod.Spec.HostUsers == nil || *pod.Spec.HostUsers {
					t.Error("unsafe copy mounts")
				}
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(time.Now().Add(-time.Second))}}}}
			}
			helpers[pod.Name] = &pod
			reply(pod)
		case name == "pods":
			list := corev1.PodList{}
			if mounted {
				writer := corev1.Pod{}
				writer.Name = "writer"
				writer.Spec.Volumes = []corev1.Volume{{VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: app.Spec.PersistentStorage.ClaimName}}}}
				list.Items = append(list.Items, writer)
			}
			reply(list)
		case strings.HasSuffix(uri, "/log"):
			fmt.Fprintf(w, "FUGUE_STREAM_SHA256=%s\n", strings.Repeat("ab", 32))
		case strings.Contains(uri, "/pods/"):
			if r.Method == "DELETE" {
				delete(helpers, name)
				reply(map[string]any{})
				return
			}
			if pod := helpers[name]; pod != nil {
				reply(pod)
			} else {
				missing()
			}
		case strings.Contains(uri, "/leases/"):
			missing()
		case name == "leases":
			reply(map[string]any{})
		default:
			t.Errorf("unexpected %s %s", r.Method, uri)
			missing()
		}
	}))
	defer server.Close()
	client := &kubeClient{client: server.Client(), baseURL: server.URL}
	svc := &Service{Store: s, now: time.Now, newKubeClient: func(string) (*kubeClient, error) { return client, nil }}
	scheduling := testkit.Must(pinStorageScheduling(app, p, runtime.SchedulingConstraints{}))(t)
	source := testkit.Must(svc.ensureCapacityClaim(ctx, client, app, scheduling, ""))(t)
	if source.Project != 1001 || source.PVC == "" || writes != 1 || len(helpers) != 0 {
		t.Fatalf("missing physical binding %+v", source)
	}
	testkit.Must(svc.ensureCapacityClaim(ctx, client, app, scheduling, ""))(t)
	old := claims[source.Claim]
	old.UID = "replacement"
	if _, err := svc.ensureCapacityClaim(ctx, client, app, scheduling, ""); err == nil {
		t.Fatal("adopted same-name PVC")
	}
	old.UID = types.UID(source.PVC)
	delete(claims, source.Claim)
	if _, err := svc.ensureCapacityClaim(ctx, client, app, scheduling, ""); err == nil || writes != 1 {
		t.Fatal("recreated missing data")
	}
	claims[source.Claim] = old
	mounted = true
	if err := verifyClaimsQuiescent(ctx, client, ns, source.Claim, "", "", ""); err == nil {
		t.Fatal("ignored active source")
	}
	mounted = false
	zero := 0
	stop := testkit.Must(s.CreateOperation(model.Operation{Type: model.OperationTypeScale, AppID: app.ID, TenantID: tenant.ID, DesiredReplicas: &zero}))(t)
	stop = queuetest.MustStart(t, s.OperationQueue(), stop)
	testkit.Must(s.CompleteManagedOperationGuarded(stop, nil, "", "", nil, nil, nil))(t)
	app = testkit.Must(s.GetApp(app.ID))(t)
	req := sc.Request{Reservation: "20Gi", AllowDowntime: true, AllowReplacement: true}
	view := testkit.Must(s.StorageCapacity(ctx, app, req))(t)
	if !view.Plan.Executable {
		t.Fatalf("upgrade blocked: %+v", view.Plan)
	}
	req.Digest, req.Revision = view.Plan.Digest, &view.Revision
	op := testkit.Must(s.CreateStorageCapacityAction(model.Operation{Type: sc.Action, AppID: app.ID, TenantID: app.TenantID}, req, view.SpecHash, "fixture", "a", "hash"))(t)
	op = queuetest.MustStart(t, s.OperationQueue(), op)
	if err := svc.executeStorageCapacity(ctx, op, app); err != nil {
		t.Fatal(err)
	}
	active := testkit.Must(s.GetApp(app.ID))(t)
	verified := testkit.Must(s.StorageCapacity(ctx, active, sc.Request{}))(t)
	if copies != 1 || writes != 2 || len(helpers) != 0 || active.Spec.Replicas != 0 || verified.VolumeID != source.ID || verified.Revision != 2 || verified.Effective.Reserved == nil || *verified.Effective.Reserved != 20<<30 {
		t.Fatalf("unexpected cutover %+v", verified)
	}
}

func TestCapacityFenceKeepsDeploymentSelectorAndExcludesOtherWriters(t *testing.T) {
	app := model.App{ID: "app_copy", TenantID: "tenant_test", Name: "sample", Spec: model.AppSpec{Image: "registry.example/test", Replicas: 1, Ports: []int{8080}}}
	routing := appFenceLeaseName(app)
	var copyLease kubeLease
	epoch := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := path.Base(r.URL.Path)
		if name == routing {
			if r.Method != http.MethodGet {
				t.Error("storage rotated the failover lease")
			}
			if epoch == 0 {
				w.WriteHeader(404)
				return
			}
			var lease kubeLease
			lease.Spec.LeaseTransitions = epoch
			json.NewEncoder(w).Encode(lease)
			return
		}
		if r.Method == http.MethodGet {
			if copyLease.Metadata.Name != name {
				w.WriteHeader(404)
				return
			}
		} else {
			if err := json.NewDecoder(r.Body).Decode(&copyLease); err != nil || copyLease.Metadata.Name == routing {
				t.Error("unexpected writer lease")
			}
		}
		json.NewEncoder(w).Encode(copyLease)
	}))
	defer server.Close()
	c := &kubeClient{client: server.Client(), baseURL: server.URL}
	s := &Service{now: time.Now}
	ctx := t.Context()
	objects := runtime.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
	before := sc.Digest(nestedObjectValue(objects[0], "spec", "selector"))
	for range 2 {
		mustNoErr(t, s.renewCapacityFence(ctx, c, app, "copy-1", ""))
	}
	if s.renewCapacityFence(ctx, c, app, "copy-2", "") == nil {
		t.Fatal("second writer took over an unexpired copy")
	}
	current := testkit.Must(s.currentAppFenceEpoch(ctx, c, app))(t)
	decorateManagedAppObjectsWithFenceEpoch(objects, app, current)
	if current != "" || before != sc.Digest(nestedObjectValue(objects[0], "spec", "selector")) {
		t.Fatal("offline copy broke immutable Deployment selector")
	}
	epoch = 2
	if s.renewCapacityFence(ctx, c, app, "copy-1", "") == nil {
		t.Fatal("ignored concurrent routing change")
	}
	mustNoErr(t, s.renewCapacityFence(ctx, c, app, "copy-1", "2"))
}

func TestAdoptionFencesOnlyTheReviewedPrimary(t *testing.T) {
	src := sc.LegacySource{ServiceID: "service", Namespace: "tenant", Cluster: "primary", OwnerUID: "old-uid", SystemID: "123"}
	for _, tc := range []string{"empty-status", "previous-transfer", "different-plan", "replaced", "already-frozen", "new-system"} {
		t.Run(tc, func(t *testing.T) {
			m := map[string]string{runtime.CloudNativePGHibernationAnno: runtime.CloudNativePGHibernationOn}
			uid, id := src.OwnerUID, ""
			plan := coldStateName(src.ServiceID)
			switch tc {
			case "different-plan":
				m[coldMigrationAnnotation] = coldStateName("foreign")
			case "previous-transfer":
				m[coldMigrationAnnotation] = plan
			case "replaced":
				uid = "other"
			case "new-system":
				id = "124"
			case "already-frozen":
				m[coldMigrationAnnotation] = plan
				m[coldReconciliationAnnotation] = coldReconciliationDisabled
				m["cnpg.io/fencedInstances"] = `["*"]`
			}
			patched := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					json.NewEncoder(w).Encode(map[string]any{"metadata": metav1.ObjectMeta{Name: src.Cluster, Namespace: src.Namespace, UID: types.UID(uid), ResourceVersion: "41", Annotations: m}, "status": map[string]string{"systemID": id}})
					return
				}
				var body struct {
					Metadata metav1.ObjectMeta `json:"metadata"`
				}
				if r.Method != http.MethodPatch || json.NewDecoder(r.Body).Decode(&body) != nil || string(body.Metadata.UID) != src.OwnerUID || body.Metadata.ResourceVersion != "41" ||
					body.Metadata.Annotations[coldMigrationAnnotation] != plan || body.Metadata.Annotations["cnpg.io/fencedInstances"] != `["*"]` ||
					body.Metadata.Annotations[coldReconciliationAnnotation] != coldReconciliationDisabled {
					t.Error("source was not fenced under the expected identity")
				}
				patched = true
				fmt.Fprint(w, "{}")
			}))
			defer server.Close()
			err := freezePostgresSource(t.Context(), &kubeClient{client: server.Client(), baseURL: server.URL}, src)
			apply := tc == "empty-status" || tc == "previous-transfer"
			if patched != apply || (err == nil) != (apply || tc == "already-frozen") {
				t.Fatalf("unexpected source transition, patched=%v err=%v", patched, err)
			}
		})
	}
}
