package controller

import (
	"context"
	"fmt"
	"net/url"

	"fugue/internal/model"
	"fugue/internal/runtime"
	corev1 "k8s.io/api/core/v1"
)

// A pre-commit failure gives the same disk back to the original cluster.
// Never release its fence unless the original PV is bound to its own PVC and
// any destination instance has stopped. Unknown execution states fail closed.
func (s *Service) rollbackTransferVolume(ctx context.Context, c *kubeClient, op model.Operation, m *transferDatabase) error {
	st := m.state
	cl, found, err := c.getCloudNativePGCluster(ctx, m.src, st.SourceName)
	if err != nil || !found || cl.Metadata.UID != st.SourceUID {
		return fmt.Errorf("cannot establish original cluster identity for rollback")
	}
	if cl.Metadata.Annotations[coldMigrationAnnotation] != op.ID {
		return nil
	}
	if st.TransferVolume == nil {
		return fmt.Errorf("missing disk identity for rollback")
	}
	if err := s.checkTransferOwner(op); err != nil {
		return err
	}
	if err := deleteColdPod(ctx, c, m.dst, m.targetRef().Name+"-verify", coldStateName(st.ServiceID)); err != nil {
		return err
	}
	target, exists, err := c.getCloudNativePGCluster(ctx, m.dst, st.TargetName)
	if err != nil {
		return err
	}
	if exists {
		if !st.PrimaryPrepared || target.Metadata.UID == "" || (st.TargetUID != "" && st.TargetUID != target.Metadata.UID) ||
			target.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(st.ServiceID) ||
			target.Metadata.Labels[runtime.FugueLabelTenantID] != m.db.TenantID || target.Metadata.Labels[runtime.FugueLabelBackingServiceID] != st.ServiceID {
			return fmt.Errorf("target changed before transfer rollback")
		}
		st.TargetUID = target.Metadata.UID
		if err := m.stopPrimary(ctx, c, m.dst, st.TargetUID); err != nil {
			return err
		}
	} else if st.TargetUID != "" {
		return fmt.Errorf("destination cluster disappeared unexpectedly")
	}
	guard := func() error {
		if err := s.checkTransferOwner(op); err != nil {
			return err
		}
		if err := m.checkQuiesced(ctx, c, m.src, st.SourceUID); err != nil {
			return err
		}
		if exists {
			return m.checkQuiesced(ctx, c, m.dst, st.TargetUID)
		}
		if _, found, err := c.getCloudNativePGCluster(ctx, m.dst, st.TargetName); err != nil || found {
			return fmt.Errorf("unverified destination during rollback")
		}
		return coldPrimaryUnused(ctx, c, m.dst, m.targetRef().Name)
	}
	source := m.sourceRef()
	claim, ok, err := c.getPersistentVolumeClaim(ctx, m.src, source.Name)
	if err != nil {
		return err
	}
	for ok && claim.Metadata.DeletionTimestamp != "" && claim.Metadata.UID == st.SourcePVCUID {
		if err := postgresRollbackPoll(ctx); err != nil {
			return err
		}
		claim, ok, err = c.getPersistentVolumeClaim(ctx, m.src, source.Name)
		if err != nil {
			return err
		}
	}
	if !ok || claim.Metadata.UID != st.SourcePVCUID {
		if err := guard(); err != nil {
			return err
		}
		pv, err := m.readTransferPV(ctx, c)
		if err != nil {
			return err
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || pv.Spec.ClaimRef == nil {
			return fmt.Errorf("unprotected disk during rollback")
		}
		if !ok {
			if err := m.createPinnedClaim(ctx, c, source, true); err != nil {
				return err
			}
			claim, ok, err = c.getPersistentVolumeClaim(ctx, m.src, source.Name)
			if err != nil {
				return err
			}
		}
		if !ok || claim.Metadata.Annotations[coldMigrationAnnotation] != op.ID || claim.Metadata.UID == "" || claim.Spec.VolumeName != st.SourcePV {
			return fmt.Errorf("restored claim has unexpected identity")
		}
		restored := transferRef(m.src, source.Name, claim.Metadata.UID)
		from := m.targetRef()
		if transferRefMatches(pv.Spec.ClaimRef, source) {
			from = source
		}
		if err := m.handoffPV(ctx, c, from, restored, guard); err != nil {
			return err
		}
		source = restored
	}
	if err := s.checkTransferOwner(op); err != nil {
		return err
	}
	if err := m.setReclaimPolicy(ctx, c, source, st.TransferVolume.Policy); err != nil {
		return err
	}
	if err := m.releaseSource(ctx, c, op); err != nil {
		return err
	}
	for {
		live, ok, err := c.getCloudNativePGCluster(ctx, m.src, st.SourceName)
		if err != nil || !ok || live.Metadata.UID != st.SourceUID {
			return fmt.Errorf("original cluster identity unavailable during recovery")
		}
		if live.Status.ReadyInstances == 1 && live.Status.SystemID == st.SystemID && live.Status.CurrentPrimary == st.SourcePVC && cloudNativePGClusterNonHibernated(live) {
			break
		}
		if err := postgresRollbackPoll(ctx); err != nil {
			return err
		}
	}
	// The source is serving again. Only clean up resources owned by this
	// transfer. Never withhold the application for a stale diagnostic record.
	if err := m.cleanupAbortedTransfer(ctx, c); err != nil && s.Logger != nil {
		s.Logger.Printf("transfer %s retained an isolated destination record: %v", op.ID, err)
	}
	return nil
}

func (m *transferDatabase) cleanupAbortedTransfer(ctx context.Context, c *kubeClient) error {
	st := m.state
	if st.TargetUID != "" {
		if err := m.retireEmptyCluster(ctx, c, m.dst, st.TargetUID); err != nil {
			return err
		}
	}
	name := runtime.ManagedPostgresCredentialSecretName(m.db.ID, m.app.ID, *m.db.Spec.Postgres)
	cred := "/api/v1/namespaces/" + url.PathEscape(m.dst) + "/secrets/" + url.PathEscape(name)
	obj, exists, err := c.getRawObject(ctx, cred)
	if err != nil {
		return err
	}
	if exists {
		meta := normalizeKubeMap(obj["metadata"])
		if normalizeKubeMap(meta["annotations"])[coldMigrationAnnotation] != st.IntentHash || objectLabels(obj)[runtime.FugueLabelBackingServiceID] != st.ServiceID {
			return fmt.Errorf("credential identity changed")
		}
		if err := c.deleteObjectWithUID(ctx, cred, objectStringField(meta, "uid"), objectStringField(meta, "resourceVersion")); err != nil {
			return err
		}
	}
	// An untouched reservation remains transferable after a fresh review.
	// Reset the receipt only after the source is fully bound and ready.
	claim, found, err := c.getPersistentVolumeClaim(ctx, m.dst, m.targetRef().Name)
	if err != nil {
		return err
	}
	if found {
		if claim.Metadata.UID != st.PrimaryPVCUID || claim.Status.Phase != "Pending" || claim.Spec.VolumeName != st.SourcePV {
			return fmt.Errorf("unexpected reservation after rollback")
		}
		st.Phase = "planned"
		return saveColdState(ctx, c, m.dst, st, &m.rv)
	}
	return m.releaseTransferJournal(ctx, c)
}

func (m *transferDatabase) retireEmptyCluster(ctx context.Context, c *kubeClient, ns, uid string) error {
	if err := m.checkQuiesced(ctx, c, ns, uid); err != nil {
		return err
	}
	st := m.state
	names, err := c.listPersistentVolumeClaimNamesByLabel(ctx, ns, "cnpg.io/cluster="+st.SourceName)
	if err != nil || len(names) != 0 {
		return fmt.Errorf("refusing to retire a cluster with retained storage")
	}
	live, found, err := c.getCloudNativePGCluster(ctx, ns, st.SourceName)
	if err != nil || !found || live.Metadata.UID != uid || live.Metadata.ResourceVersion == "" {
		return fmt.Errorf("cluster identity changed before retirement")
	}
	return c.deleteObjectWithUID(ctx, cloudNativePGClusterAPIPath(ns, st.SourceName), uid, live.Metadata.ResourceVersion)
}
