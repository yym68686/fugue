package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"fugue/internal/model"
	"k8s.io/apimachinery/pkg/api/resource"
)

// A failed transfer may have stopped before the scheduler found a volume.
// Accept only the recorded claim, without a target, data source or consumer.
// A claim from the copying phase must still be unbound and unselected. A
// preallocated volume from the planned phase is checked read-only below.
func recoverTransferReservation(ctx context.Context, c *kubeClient, ns string, old, next *coldPostgresState) error {
	if old.PrimaryPVCUID == "" || old.SourcePVCUID == "" || old.SourcePVCUID != next.SourcePVCUID || old.SourcePV != next.SourcePV ||
		old.SourceSpecHash != next.SourceSpecHash || old.SystemID == "" || old.SystemID != next.SystemID || old.TargetNode != next.TargetNode ||
		old.TargetClass != next.TargetClass || old.TargetSize != next.TargetSize {
		return fmt.Errorf("storage reservation differs from the reviewed source or destination")
	}
	claim, err := coldPrimaryClaim(ctx, c, ns, old, "")
	if err != nil {
		return err
	}
	if !unusedTransferReservation(old, claim) {
		return fmt.Errorf("retained primary could contain data; refusing to overwrite it")
	}
	if err := coldPrimaryUnused(ctx, c, ns, old.TargetName+"-1"); err != nil {
		return err
	}
	next.PrimaryPVCUID = old.PrimaryPVCUID
	return nil
}

func unusedTransferReservation(st *coldPostgresState, claim map[string]any) bool {
	meta := normalizeKubeMap(claim["metadata"])
	ann := normalizeKubeMap(meta["annotations"])
	spec := normalizeKubeMap(claim["spec"])
	phase := normalizeKubeMap(claim["status"])["phase"]
	if st.PrimaryPVCUID == "" || meta["uid"] != st.PrimaryPVCUID || st.PrimaryPrepared || st.TargetUID != "" || len(mapSlice(meta["ownerReferences"])) != 0 ||
		spec["dataSource"] != nil || spec["dataSourceRef"] != nil || ann["cnpg.io/pvcStatus"] != nil {
		return false
	}
	if st.Phase == "planned" && st.FileDigest == "" && st.ControlDigest == "" && phase == "Bound" {
		return objectStringField(spec, "volumeName") != ""
	}
	return (st.Phase == "copying" || st.Phase == "planned") && phase == "Pending" && objectStringField(spec, "volumeName") == "" &&
		objectStringField(ann, pvcSelectedNodeAnnotation) == "" && objectStringField(ann, "pv.kubernetes.io/bind-completed") == "" &&
		objectStringField(ann, "pv.kubernetes.io/bound-by-controller") == ""
}

// Check the whole project's requirements together. A successful inventory
// check alone cannot reserve space or resolve WaitForFirstConsumer claims.
func (s *Service) reserveTransferStorage(ctx context.Context, c *kubeClient, op model.Operation, moves []*transferDatabase) error {
	requirements := map[string]*managedPostgresLocalPVCapacityRequirement{}
	for _, m := range moves {
		st := m.state
		if st.Phase != "planned" {
			continue
		}
		size, err := resource.ParseQuantity(st.TargetSize)
		if err != nil || size.Sign() <= 0 || size.Value() <= 0 {
			return fmt.Errorf("invalid requested transfer size for %s", st.ServiceID)
		}
		node, found, err := c.getNode(ctx, st.TargetNode)
		if err != nil {
			return err
		}
		if !found || !managedSharedNodeSchedulable(node) || !nodeLabelsMatchSelector(node.Metadata.Labels, m.scheduling.NodeSelector) {
			return fmt.Errorf("destination storage node %s is unavailable for %s", st.TargetNode, st.ServiceID)
		}
		name := st.TargetName + "-1"
		p, err := loadStoragePlacement(ctx, c, m.dst, []storageClaimRequest{{Name: name, Class: st.TargetClass, RequestedBytes: size.Value()}})
		if err != nil {
			return err
		}
		if reason := p.rejection(node); reason != "" {
			return fmt.Errorf("destination storage on %s: %s", st.TargetNode, reason)
		}
		claim := p.claims[0]
		if string(claim.pvc.UID) != st.PrimaryPVCUID {
			return fmt.Errorf("destination claim identity changed before reservation")
		}
		if claim.class.Provisioner != openEBSLocalLVMProvisioner || claim.pv != nil {
			continue
		}
		sc := kubeStorageClass{Parameters: claim.class.Parameters}
		vg := managedPostgresLocalPVVolumeGroup(sc, kubePersistentVolume{})
		if vg == "" {
			pv, ok, err := c.getPersistentVolume(ctx, st.SourcePV)
			if err != nil || !ok {
				return fmt.Errorf("source volume group unavailable for %s", name)
			}
			vg = managedPostgresLocalPVVolumeGroup(sc, pv)
		}
		if err := addPostgresLocalPVRequirement(requirements, st.TargetNode, vg, name, size.Value()); err != nil {
			return err
		}
	}
	if err := s.checkPostgresLocalPVCapacity(requirements); err != nil {
		return err
	}
	for _, m := range moves {
		if m.state.Phase != "planned" {
			continue
		}
		if err := s.checkTransferOwner(op); err != nil {
			return err
		}
		if err := m.reservePrimary(ctx, c); err != nil {
			return fmt.Errorf("reserve primary for %s on %s: %w", m.state.ServiceID, m.state.TargetNode, err)
		}
	}
	return nil
}

func (m *transferDatabase) reservePrimary(ctx context.Context, c *kubeClient) error {
	st := m.state
	if err := ensureColdPrimaryClaim(ctx, c, m.dst, st, &m.rv); err != nil {
		return err
	}
	name := st.TargetName + "-1"
	probe := coldStateName(st.ServiceID) + "-reserve"
	plan := coldStateName(st.ServiceID)
	if err := deleteColdPod(ctx, c, m.dst, probe, plan); err != nil {
		return err
	}
	if err := coldPrimaryUnused(ctx, c, m.dst, name); err != nil {
		return err
	}
	// Never start postgres, read secrets, change ownership or write to the
	// destination. A fresh filesystem may have a lost+found directory.
	spec := map[string]any{"restartPolicy": "Never", "automountServiceAccountToken": false, "activeDeadlineSeconds": 180,
		"containers": []map[string]any{{"name": "reserve", "image": st.Image,
			"command":         []string{"python3", "-B", "-c", "import os,sys; sys.exit(1 if set(os.listdir('/seed')) - {'lost+found'} else 0)"},
			"securityContext": map[string]any{"runAsUser": 0, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}}},
			"volumeMounts":    []map[string]any{{"name": "data", "mountPath": "/seed", "readOnly": true}}}},
		"volumes": []map[string]any{{"name": "data", "persistentVolumeClaim": map[string]any{"claimName": name, "readOnly": true}}}}
	applyMovableRWOScheduling(spec, m.scheduling)
	obj := movableRWOPodObject(m.dst, probe, map[string]string{coldMigrationAnnotation: plan}, spec)
	var created kubePod
	if _, err := c.doRequest(ctx, http.MethodPost, "/api/v1/namespaces/"+url.PathEscape(m.dst)+"/pods", "application/json", obj, &created); err != nil {
		return err
	}
	if created.ObservedUID == "" {
		return fmt.Errorf("destination mount probe was not acknowledged")
	}
	err := waitForMovableRWOPodSucceeded(ctx, c, m.dst, probe, 3*time.Minute)
	cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	if e := c.deleteObjectWithUID(cleanup, "/api/v1/namespaces/"+url.PathEscape(m.dst)+"/pods/"+url.PathEscape(probe), created.ObservedUID); e != nil {
		return fmt.Errorf("release read-only volume probe: %w", e)
	}
	if err != nil {
		return fmt.Errorf("destination did not mount as an empty volume: %w", err)
	}
	if err := waitForMovableRWOPodDeleted(ctx, c, m.dst, probe); err != nil {
		return err
	}
	claim, err := coldPrimaryClaim(ctx, c, m.dst, st, "")
	if err != nil {
		return err
	}
	if normalizeKubeMap(claim["status"])["phase"] != "Bound" || objectStringField(normalizeKubeMap(claim["spec"]), "volumeName") == "" {
		return fmt.Errorf("destination volume binding not confirmed")
	}
	return coldPrimaryUnused(ctx, c, m.dst, name)
}
