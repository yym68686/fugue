package controller

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	corev1 "k8s.io/api/core/v1"
)

// Hibernate a healthy primary first. Fencing a running CNPG instance first
// would make it unready and prevent declarative hibernation from completing.
// Only after the operator acknowledges hibernation do we pin reconciliation
// and require the absence of consumers on the healthy storage node.
func (m *transferDatabase) stopPrimary(ctx context.Context, c *kubeClient, ns, uid string) error {
	st := m.state
	owner := st.IntentHash
	if ns == m.dst {
		owner = coldStateName(st.ServiceID)
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	for {
		cl, ok, err := c.getCloudNativePGCluster(ctx, ns, st.SourceName)
		if err != nil {
			return err
		}
		meta := cl.Metadata
		if !ok || uid == "" || meta.UID != uid || meta.DeletionTimestamp != "" || meta.ResourceVersion == "" || cl.Spec.Instances != 1 {
			return fmt.Errorf("database identity changed before hibernation")
		}
		marker := meta.Annotations[coldMigrationAnnotation]
		if marker != owner && (marker != "" || ns != m.src || cl.Status.SystemID != st.SystemID || !cloudNativePGClusterNonHibernated(cl)) {
			return fmt.Errorf("database has a conflicting transfer or system identifier")
		}
		if cl.Status.SystemID != "" && cl.Status.SystemID != st.SystemID {
			return fmt.Errorf("database system identity changed")
		}
		if cloudNativePGClusterHibernated(cl) && marker == owner && meta.Annotations[coldReconciliationAnnotation] == coldReconciliationDisabled && meta.Annotations["cnpg.io/fencedInstances"] == `["*"]` {
			return m.checkQuiesced(ctx, c, ns, uid)
		}
		changes := map[string]string{}
		switch {
		case cloudNativePGHibernationAnnotation(cl) != runtime.CloudNativePGHibernationOn:
			if meta.Annotations[coldReconciliationAnnotation] != "" || (meta.Annotations["cnpg.io/fencedInstances"] != "" && meta.Annotations["cnpg.io/fencedInstances"] != "[]") {
				return fmt.Errorf("database already paused by another actor")
			}
			changes[runtime.CloudNativePGHibernationAnno] = runtime.CloudNativePGHibernationOn
			changes[coldMigrationAnnotation] = owner
		case cloudNativePGClusterHibernated(cl) && marker == owner:
			changes[coldReconciliationAnnotation] = coldReconciliationDisabled
			changes["cnpg.io/fencedInstances"] = `["*"]`
		}
		if len(changes) > 0 {
			body := map[string]any{"metadata": map[string]any{"uid": uid, "resourceVersion": meta.ResourceVersion, "annotations": changes}}
			status, err := c.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(ns, st.SourceName), "application/merge-patch+json", body, nil)
			if err != nil && status != http.StatusConflict {
				return err
			}
		}
		if err := postgresRollbackPoll(ctx); err != nil {
			return fmt.Errorf("wait for hibernation of %s/%s: %w", ns, st.SourceName, err)
		}
	}
}

func (m *transferDatabase) checkQuiesced(ctx context.Context, c *kubeClient, ns, uid string) error {
	st := m.state
	cluster, ok, err := c.getCloudNativePGCluster(ctx, ns, st.SourceName)
	if err != nil {
		return err
	}
	marker, claim := st.IntentHash, st.SourcePVC
	if ns == m.dst {
		marker, claim = coldStateName(st.ServiceID), st.TargetName+"-1"
	}
	ann := cluster.Metadata.Annotations
	if !ok || uid == "" || cluster.Metadata.UID != uid || cluster.Metadata.DeletionTimestamp != "" || ann[coldMigrationAnnotation] != marker ||
		!cloudNativePGClusterHibernated(cluster) || ann[coldReconciliationAnnotation] != coldReconciliationDisabled || ann["cnpg.io/fencedInstances"] != `["*"]` {
		return fmt.Errorf("database hibernation or fencing changed for %s/%s", ns, st.SourceName)
	}
	if _, found, err := c.getPod(ctx, ns, claim); err != nil || found {
		return fmt.Errorf("database pod termination not confirmed for %s/%s", ns, claim)
	}
	if err := coldPrimaryUnused(ctx, c, ns, claim); err != nil {
		return err
	}
	node, ok, err := c.getNode(ctx, st.SourceNode)
	if err != nil || !ok || !kubeNodeReady(node) {
		return fmt.Errorf("cannot confirm stopped writer on %s", st.SourceNode)
	}
	return nil
}

func (s *Service) handoffTransferDatabase(ctx context.Context, c *kubeClient, op model.Operation, m *transferDatabase) error {
	st := m.state
	guard := func() error {
		if err := s.checkTransferOwner(op); err != nil {
			return err
		}
		return m.checkQuiesced(ctx, c, m.src, st.SourceUID)
	}
	if st.Phase == "planned" {
		// Persist the transition before the first shutdown request. After a
		// restart there may no longer be a source pod to inspect.
		if err := s.verifyColdSourceIdentity(ctx, c, m.src, st); err != nil {
			return err
		}
		if err := m.checkPendingClaim(ctx, c, m.targetRef()); err != nil {
			return err
		}
		st.Phase = "rebinding"
		if err := saveColdState(ctx, c, m.dst, st, &m.rv); err != nil {
			return err
		}
	}
	s.updateManagedPostgresTransitionProgress(op.ID, "Hibernating the original primary and protecting its volume")
	if err := m.stopPrimary(ctx, c, m.src, st.SourceUID); err != nil {
		return err
	}
	if err := guard(); err != nil {
		return err
	}
	pv, err := m.readTransferPV(ctx, c)
	if err != nil {
		return err
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		if err := m.setReclaimPolicy(ctx, c, m.sourceRef(), corev1.PersistentVolumeReclaimRetain); err != nil {
			return err
		}
	}
	s.updateManagedPostgresTransitionProgress(op.ID, "Transferring the retained volume to its pinned destination claim")
	if err := m.handoffPV(ctx, c, m.sourceRef(), m.targetRef(), guard); err != nil {
		return err
	}
	if err := guard(); err != nil {
		return err
	}
	if err := m.verifyPrimary(ctx, c); err != nil {
		return err
	}
	if err := guard(); err != nil {
		return err
	}
	if err := s.isolateTransferTarget(ctx, c, m); err != nil {
		return err
	}
	pg := *m.db.Spec.Postgres
	pg.StorageSize, pg.StorageClassName, pg.PrimaryNodeName, pg.Image = st.TargetSize, st.TargetClass, st.TargetNode, st.Image
	if err := m.ensureCredential(ctx, c, pg); err != nil {
		return err
	}
	if err := s.ensureColdTarget(ctx, c, m.dst, st, m.app, pg, m.scheduling); err != nil {
		return err
	}
	s.updateManagedPostgresTransitionProgress(op.ID, "Verifying the original PostgreSQL identity in its destination workspace")
	primary, err := s.waitColdPostgresPrimary(ctx, c, m.dst, st.TargetName, op.ID, pg)
	if err != nil {
		return err
	}
	if primary != m.targetRef().Name {
		return fmt.Errorf("destination did not adopt the retained primary")
	}
	dst, ok, err := c.getCloudNativePGCluster(ctx, m.dst, st.TargetName)
	if err != nil || !ok || dst.Metadata.UID == "" || st.TargetUID != "" && st.TargetUID != dst.Metadata.UID {
		return fmt.Errorf("destination cluster identity changed")
	}
	st.TargetUID = dst.Metadata.UID
	if err := m.verifyCutover(ctx, c, op); err != nil {
		return err
	}
	st.Phase = "verified"
	return saveColdState(ctx, c, m.dst, st, &m.rv)
}

func (m *transferDatabase) verifyPrimary(ctx context.Context, c *kubeClient) error {
	st := m.state
	if _, err := m.boundVolume(ctx, c, m.targetRef()); err != nil {
		return err
	}
	if cl, ok, err := c.getCloudNativePGCluster(ctx, m.dst, st.TargetName); err != nil {
		return err
	} else if ok {
		if !st.PrimaryPrepared || cl.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(st.ServiceID) {
			return fmt.Errorf("unverified target cluster already exists")
		}
		_, err := coldPrimaryClaim(ctx, c, m.dst, st, cl.Metadata.UID)
		return err
	}
	if st.TargetUID != "" {
		return fmt.Errorf("activated target disappeared")
	}
	name := m.targetRef().Name
	if err := deleteColdPod(ctx, c, m.dst, name+"-verify", coldStateName(st.ServiceID)); err != nil {
		return err
	}
	if err := coldPrimaryUnused(ctx, c, m.dst, name); err != nil {
		return err
	}
	if _, err := coldPrimaryClaim(ctx, c, m.dst, st, ""); err != nil {
		return err
	}
	tmp := *st
	tmp.SeedName, tmp.SeedUID = name, st.PrimaryPVCUID
	layout := coldFileEvidence{DataPath: st.SourceDataPath, UID: st.SourceRunAsUser, GID: st.SourceRunAsGroup}
	ev, err := verifyColdSeedFiles(ctx, c, m.dst, &tmp, layout, m.scheduling)
	if err != nil {
		return err
	}
	if ev.SystemID != st.SystemID || ev.FileDigest == "" || ev.ControlDigest == "" || (st.FileDigest != "" && (st.FileDigest != ev.FileDigest || st.ControlDigest != ev.ControlDigest)) {
		return fmt.Errorf("retained volume does not match the original system")
	}
	st.FileDigest, st.ControlDigest, st.PrimaryPrepared = ev.FileDigest, ev.ControlDigest, true
	if err := saveColdState(ctx, c, m.dst, st, &m.rv); err != nil {
		return err
	}
	if err := coldPrimaryUnused(ctx, c, m.dst, name); err != nil {
		return err
	}
	if _, err := m.boundVolume(ctx, c, m.targetRef()); err != nil {
		return err
	}
	claim, err := coldPrimaryClaim(ctx, c, m.dst, st, "")
	if err != nil {
		return err
	}
	return handoffColdPrimaryClaim(ctx, c, transferClaimPath(m.targetRef()), claim, st)
}

func (m *transferDatabase) verifyCutover(ctx context.Context, c *kubeClient, op model.Operation) error {
	st := m.state
	if op.ID != st.IntentHash || !st.PrimaryPrepared || st.TargetUID == "" || st.SystemID == "" {
		return fmt.Errorf("incomplete transfer identity")
	}
	if err := m.checkQuiesced(ctx, c, m.src, st.SourceUID); err != nil {
		return err
	}
	if _, ok, err := c.getPersistentVolumeClaim(ctx, m.src, st.SourcePVC); err != nil || ok {
		return fmt.Errorf("source claim still present or unobservable")
	}
	dst, found, err := c.getCloudNativePGCluster(ctx, m.dst, st.TargetName)
	if err != nil || !found || dst.Metadata.UID != st.TargetUID || dst.Metadata.DeletionTimestamp != "" || dst.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(st.ServiceID) ||
		dst.Metadata.Labels[runtime.FugueLabelTenantID] != m.db.TenantID || dst.Metadata.Labels[runtime.FugueLabelBackingServiceID] != st.ServiceID ||
		dst.Status.ReadyInstances != 1 || dst.Status.CurrentPrimary != m.targetRef().Name || dst.Status.SystemID != st.SystemID {
		return fmt.Errorf("destination system identity or primary readiness changed")
	}
	claim, err := coldPrimaryClaim(ctx, c, m.dst, st, st.TargetUID)
	if err != nil {
		return err
	}
	if len(mapSlice(normalizeKubeMap(claim["metadata"])["ownerReferences"])) != 1 {
		return fmt.Errorf("target did not take ownership of its claim")
	}
	pv, err := m.boundVolume(ctx, c, m.targetRef())
	if err != nil {
		return err
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		return fmt.Errorf("source volume protection changed before commit")
	}
	return nil
}
