package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	sc "fugue/internal/storagecapacity"
	"fugue/internal/store"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Project the service's volume onto the common PVC provisioning interface.
// Its ID is the backing service ID. This is never persisted as an app.
func postgresCapacityOwner(svc model.BackingService, operation string) model.App {
	pg := svc.Spec.Postgres
	name := sc.PostgresTarget(operation)
	return model.App{ID: svc.ID, TenantID: svc.TenantID, ProjectID: svc.ProjectID, Name: name, Spec: model.AppSpec{
		RuntimeID: pg.RuntimeID, PersistentStorage: &model.AppPersistentStorageSpec{
			StorageClassName: sc.NodeElasticClass, StorageReservation: "0", StorageSize: pg.StorageSize, ClaimName: name + "-1",
		}}}
}

func checkOfflinePostgres(ctx context.Context, c *kubeClient, owner model.App, target sc.Binding, scheduling runtime.SchedulingConstraints, image, systemID, operation string) error {
	if !sc.ValidPostgresID(systemID) {
		return sc.RevisionChanged()
	}
	ns, name := runtime.NamespaceForTenant(owner.TenantID), "verify-"+target.Claim
	if err := verifyClaimsQuiescent(ctx, c, ns, target.Claim, "", name, operation); err != nil {
		return err
	}
	script := runtime.RequireStorageUserNamespace + `
export LC_ALL=C
cd /mount/pgdata
test ! -e postmaster.pid
test -f PG_VERSION
pg_controldata -D . | awk -F ': *' -v want="$1" '
  $1=="Database cluster state" && $2=="shut down" { down=1 }
  $1=="Database system identifier" && ("id" $2)==("id" want) { same=1 }
  END {exit !(down && same)}'
pg_checksums --check -D .
`
	spec := map[string]any{
		"hostUsers": false, "restartPolicy": "Never", "automountServiceAccountToken": false, "activeDeadlineSeconds": 600,
		"securityContext": map[string]any{"runAsUser": 26, "runAsGroup": 26, "runAsNonRoot": true, "seccompProfile": map[string]string{"type": "RuntimeDefault"}},
		"volumes":         []map[string]any{{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": target.Claim, "readOnly": true}}},
		"containers": []map[string]any{{
			"name": "verify", "image": image, "command": []string{"/bin/sh", "-ec", script, "verify", systemID},
			"volumeMounts":    []map[string]any{{"name": "data", "mountPath": "/mount", "readOnly": true}},
			"securityContext": map[string]any{"readOnlyRootFilesystem": true, "allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []string{"ALL"}}},
		}},
	}
	labels := capacityIdentity(owner, target)
	labels["fugue.pro/capacity-operation"] = operation
	applyMovableRWOScheduling(spec, scheduling)
	obj := movableRWOPodObject(ns, name, labels, spec)
	pod, err := runCapacityPod(ctx, c, ns, name, obj, target.PVC, scheduling, 11*time.Minute)
	if err != nil {
		return fmt.Errorf("validate offline PostgreSQL control file and checksums: %w", err)
	}
	if err = c.deletePodWithUID(ctx, ns, name, string(pod.UID)); err != nil {
		return err
	}
	return waitForMovableRWOPodDeleted(ctx, c, ns, name)
}

// Validate the provisioned identity on both sides of the CNPG handoff. A
// controller owner is legal only after adoption by this very Cluster UID.
func (s *Service) checkPrimaryBinding(ctx context.Context, c *kubeClient, owner model.App, b sc.Binding, scheduling runtime.SchedulingConstraints, uid string) (corev1.PersistentVolumeClaim, error) {
	var pvc corev1.PersistentVolumeClaim
	pool, err := s.Store.AppStoragePool(ctx, owner)
	if err != nil {
		return pvc, err
	}
	current, err := capacityBindingFor(owner, pool, b.Operation)
	if err != nil || current != b || b.Placement.Source != sc.PostgresAdoption || b.PVC == "" || b.PV == "" {
		return pvc, sc.RevisionChanged()
	}
	if _, err = pool.VerifyBinding(b, time.Now().UTC()); err != nil {
		return pvc, err
	}
	node, err := capacityNode(ctx, c, pool.Policy, scheduling)
	if err != nil {
		return pvc, err
	}
	path := "/api/v1/namespaces/" + url.PathEscape(runtime.NamespaceForTenant(owner.TenantID)) + "/persistentvolumeclaims/" + url.PathEscape(b.Claim)
	if _, err = c.doJSON(ctx, http.MethodGet, path, nil, &pvc); err != nil {
		return pvc, err
	}
	checked := pvc
	if uid != "" {
		ref := metav1.GetControllerOf(&pvc)
		if len(pvc.OwnerReferences) != 1 || ref == nil || ref.Kind != runtime.CloudNativePGClusterKind || ref.APIVersion != runtime.CloudNativePGAPIVersion || ref.Name != owner.Name || string(ref.UID) != uid || pvc.Labels["cnpg.io/cluster"] != owner.Name || pvc.Labels["cnpg.io/instanceName"] != b.Claim || pvc.Labels["cnpg.io/pvcRole"] != "PG_DATA" {
			return pvc, sc.RevisionChanged()
		}
		checked.OwnerReferences = nil
	}
	if err = checkCapacityPVC(checked, owner, b, pool.Policy.Node); err != nil {
		return pvc, err
	}
	var pv corev1.PersistentVolume
	if _, err = c.doJSON(ctx, http.MethodGet, "/api/v1/persistentvolumes/"+url.PathEscape(pvc.Spec.VolumeName), nil, &pv); err != nil {
		return pvc, err
	}
	return pvc, checkCapacityPV(pvc, pv, node, b)
}

func freezePostgresSource(ctx context.Context, c *kubeClient, src sc.LegacySource) error {
	cluster, found, err := c.getCloudNativePGCluster(ctx, src.Namespace, src.Cluster)
	if err != nil {
		return err
	}
	m := cluster.Metadata
	if !found || m.UID != src.OwnerUID || m.ResourceVersion == "" || (cluster.Status.SystemID != "" && cluster.Status.SystemID != src.SystemID) || cluster.Status.ReadyInstances != 0 || m.Annotations[runtime.CloudNativePGHibernationAnno] != runtime.CloudNativePGHibernationOn {
		return sc.RevisionChanged()
	}
	plan := coldStateName(src.ServiceID)
	if prior := m.Annotations[coldMigrationAnnotation]; prior != "" && prior != plan {
		return sc.RevisionChanged()
	}
	if m.Annotations["cnpg.io/fencedInstances"] == `["*"]` && m.Annotations["cnpg.io/reconciliationLoop"] == "disabled" && m.Annotations[coldMigrationAnnotation] == plan {
		return nil
	}
	body := map[string]any{"metadata": map[string]any{"uid": m.UID, "resourceVersion": m.ResourceVersion, "annotations": map[string]string{
		coldMigrationAnnotation: plan, "cnpg.io/fencedInstances": `["*"]`, "cnpg.io/reconciliationLoop": "disabled",
	}}}
	_, err = c.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(src.Namespace, src.Cluster), "application/merge-patch+json", body, nil)
	return err
}

func (s *Service) adoptPostgresPrimary(ctx context.Context, c *kubeClient, app model.App, svc model.BackingService, op model.Operation, scheduling runtime.SchedulingConstraints, proof store.StorageCutover, verifySource func(string) error, epoch string) (*store.PostgresCutover, error) {
	src, b := *proof.Legacy, proof.Target
	owner := postgresCapacityOwner(svc, op.ID)
	pg := store.AdoptedPostgres(*svc.Spec.Postgres, src, op.ID)
	ns := src.Namespace
	st := &coldPostgresState{AppID: app.ID, ServiceID: svc.ID, SourceUID: src.OwnerUID, SourceName: src.Cluster, TargetName: pg.ServiceName, TargetClass: pg.StorageClassName, TargetSize: pg.StorageSize, TargetNode: src.Node,
		DirectBootstrap: true, PrimaryPrepared: true, PrimaryPVCUID: b.PVC, SystemID: src.SystemID, Endpoint: model.PostgresEndpointName(pg), EndpointUID: src.EndpointUID, FileDigest: proof.CopySHA256}
	// Once the target is owned, never run an offline check against a live PGDATA.
	previous, exists, err := c.getCloudNativePGCluster(ctx, ns, st.TargetName)
	if err != nil {
		return nil, err
	}
	if exists {
		if previous.Metadata.UID == "" || previous.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(svc.ID) {
			return nil, sc.RevisionChanged()
		}
		st.TargetUID = previous.Metadata.UID
	} else {
		pvc, err := s.checkPrimaryBinding(ctx, c, owner, b, scheduling, "")
		if err != nil {
			return nil, err
		}
		if err = checkOfflinePostgres(ctx, c, owner, b, scheduling, pg.Image, src.SystemID, op.ID); err != nil {
			return nil, err
		}
		if err = ensureMovableRWOSourceQuiescent(ctx, c, ns, b.Claim); err != nil {
			return nil, err
		}
		if pvc.Labels["cnpg.io/cluster"] == "" {
			path := "/api/v1/namespaces/" + url.PathEscape(ns) + "/persistentvolumeclaims/" + url.PathEscape(b.Claim)
			claim, found, err := c.getRawObject(ctx, path)
			if err != nil {
				return nil, err
			}
			m := normalizeKubeMap(claim["metadata"])
			if !found || objectStringField(m, "uid") != b.PVC || objectStringField(m, "resourceVersion") != pvc.ResourceVersion {
				return nil, sc.RevisionChanged()
			}
			if err = handoffColdPrimaryClaim(ctx, c, path, claim, st); err != nil {
				return nil, err
			}
		} else if pvc.Labels["cnpg.io/cluster"] != st.TargetName || pvc.Annotations["cnpg.io/pvcStatus"] != "ready" {
			return nil, sc.RevisionChanged()
		}
	}
	check := func() error {
		if err := s.renewCapacityFence(ctx, c, app, op.ID, epoch); err != nil {
			return err
		}
		if err := s.ensureOperationStillActiveContext(ctx, op.ID); err != nil {
			return err
		}
		if _, err := s.Store.StorageAdoption(ctx, app, op.ID); err != nil {
			return err
		}
		if err := verifySource(""); err != nil {
			return err
		}
		return freezePostgresSource(ctx, c, src)
	}
	if err = check(); err != nil {
		return nil, err
	}
	// CNPG restarts a primary when its affinity changes. Use the same
	// placement as subsequent reconciles, keeping the full storage
	// selector for the independent node and volume checks above.
	placements, err := s.managedPostgresServicePlacements(ctx, app, pg.ServiceName, app.Spec.RuntimeID, pg)
	if err != nil {
		return nil, err
	}
	if len(placements) != 1 || placements[0].NodeSelector[kubeHostnameLabelKey] != src.Node {
		return nil, sc.RevisionChanged()
	}
	if err = s.ensureColdTarget(ctx, c, ns, st, app, pg, placements[0]); err != nil {
		return nil, err
	}
	primary, err := s.waitColdPostgresPrimary(ctx, c, ns, st.TargetName, op.ID, pg)
	if err != nil {
		return nil, err
	}
	cluster, ok, err := c.getCloudNativePGCluster(ctx, ns, st.TargetName)
	if err != nil {
		return nil, err
	}
	uid := cluster.Metadata.UID
	if !ok || uid == "" || (st.TargetUID != "" && uid != st.TargetUID) || cluster.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(svc.ID) || primary != b.Claim || cluster.Status.CurrentPrimary != primary || cluster.Status.ReadyInstances != 1 || cluster.Status.SystemID != src.SystemID {
		return nil, sc.RevisionChanged()
	}
	var pod corev1.Pod
	if _, err = c.doJSON(ctx, http.MethodGet, "/api/v1/namespaces/"+url.PathEscape(ns)+"/pods/"+url.PathEscape(primary), nil, &pod); err != nil {
		return nil, err
	}
	ref := metav1.GetControllerOf(&pod)
	if ref == nil || string(ref.UID) != uid || ref.Kind != runtime.CloudNativePGClusterKind || pod.DeletionTimestamp != nil || pod.UID == "" || pod.Spec.HostUsers == nil || *pod.Spec.HostUsers || pod.Spec.NodeName != src.Node || pod.Status.PodIP == "" {
		return nil, sc.RevisionChanged()
	}
	claims := 0
	for _, v := range pod.Spec.Volumes {
		if p := v.PersistentVolumeClaim; p != nil {
			if p.ClaimName != b.Claim || p.ReadOnly {
				return nil, sc.RevisionChanged()
			}
			claims++
		}
	}
	if claims != 1 {
		return nil, sc.RevisionChanged()
	}
	if _, err = s.checkPrimaryBinding(ctx, c, owner, b, scheduling, uid); err != nil {
		return nil, err
	}
	if err = check(); err != nil {
		return nil, err
	}
	if err = switchColdStableService(ctx, c, ns, st); err != nil {
		return nil, err
	}
	if err = s.waitColdStableEndpoint(ctx, st.Endpoint+"."+ns+".svc.cluster.local", pod.Status.PodIP, pg); err != nil {
		return nil, fmt.Errorf("validate stable PostgreSQL endpoint: %w", err)
	}
	if err = check(); err != nil {
		return nil, err
	}
	return &store.PostgresCutover{SystemID: cluster.Status.SystemID, Primary: primary, ClusterUID: uid, EndpointUID: src.EndpointUID, PVC: b.PVC, Node: pod.Spec.NodeName, PodUID: string(pod.UID)}, nil
}
