package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"fugue/internal/model"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/store"

	kubeexec "k8s.io/client-go/util/exec"
)

// Source storage is never expanded or deleted. One independent ConfigMap is
// the retry anchor; after a seed is verified it is immutable, and after cutover
// neither seed nor destination may be recopied or rolled back to the old source.
func (s *Service) executeManagedDatabaseColdMigration(ctx context.Context, op model.Operation, app model.App, source kubeCloudNativePGCluster, pg model.AppPostgresSpec, targetRuntime model.Runtime) error {
	c, err := s.kubeClient()
	if err != nil {
		return err
	}
	ns := runtimepkg.NamespaceForTenant(app.TenantID)
	preflight := pg
	preflight.StorageSize, err = coldRecoveryPreflightSize(ctx, c, ns, op.ServiceID, source, pg.StorageSize)
	if err != nil {
		return err
	}
	if _, err := s.coldRecoveryPlacements(ctx, c, app, preflight, pg.PrimaryNodeName); err != nil {
		return err
	}
	if err := s.ensureManagedPostgresLifecycleOperationOwned(op); err != nil {
		return err
	}
	st, rv, err := s.prepareColdState(ctx, c, op, app, source, pg, targetRuntime)
	if err != nil {
		return err
	}
	if err := s.ensureManagedPostgresLifecycleOperationOwned(op); err != nil {
		return err
	}
	if err := s.verifyColdSourceIdentity(ctx, c, ns, st); err != nil {
		return err
	}
	currentService, err := s.Store.GetBackingService(op.ServiceID)
	if err != nil {
		return err
	}
	if currentService.Spec.Postgres == nil {
		return fmt.Errorf("source service is no longer PostgreSQL")
	}
	alreadySelected := currentService.Spec.Postgres != nil && currentService.Spec.Postgres.ServiceName == st.TargetName
	if !alreadySelected && store.PostgresSpecFingerprint(*currentService.Spec.Postgres) != st.SourceSpecHash {
		return fmt.Errorf("cold source desired configuration changed; refusing stale migration")
	}
	source, found, err := c.getCloudNativePGCluster(ctx, ns, st.SourceName)
	if err != nil || !found {
		return fmt.Errorf("cold source cluster missing: %v", err)
	}
	if err := patchColdSourceFence(ctx, c, ns, source, coldStateName(st.ServiceID)); err != nil {
		return err
	}
	if st.OfflineSource && !alreadySelected {
		if err := s.ensureColdOfflineReader(ctx, c, ns, st, &rv, op.ID); err != nil {
			return err
		}
	}
	scheduling := runtimepkg.SchedulingForRuntime(targetRuntime)
	if scheduling.NodeSelector == nil {
		scheduling.NodeSelector = map[string]string{}
	}
	scheduling.NodeSelector[kubeHostnameLabelKey] = st.TargetNode
	pg.ServiceName = st.TargetName
	pg.EndpointServiceName = st.Endpoint
	pg.PrimaryNodeName = st.TargetNode
	pg.Image = st.Image
	pg.StorageSize, err = maximumRecoveryStorageSize(pg.StorageSize, st.TargetSize)
	if err != nil {
		return err
	}
	pg.Suspended = false
	// Bootstrap only the chosen target primary first; restore the requested HA
	// below before persisting the target or touching its stable Service.
	if st.Phase == "planned" || st.Phase == "copying" {
		if alreadySelected {
			return fmt.Errorf("cold target selected before verified seed record")
		}
		s.updateManagedPostgresTransitionProgress(op.ID, "verifying fenced PostgreSQL process and physical source identity")
		var ev coldFileEvidence
		if st.OfflineSource {
			ev, err = coldSourceEvidenceForState(ctx, c, ns, st)
		} else {
			ev, err = waitColdSourceEvidence(ctx, c, ns, st.SourcePVC)
		}
		if err != nil {
			return err
		}
		if st.ControlDigest != "" && (ev.ControlDigest != st.ControlDigest || ev.SystemID != st.SystemID) {
			return fmt.Errorf("source PostgreSQL checkpoint changed after fencing")
		}
		st.SystemID, st.ControlDigest = ev.SystemID, ev.ControlDigest
		pvc, found, err := c.getPersistentVolumeClaim(ctx, ns, st.SeedName)
		if err != nil {
			return err
		}
		if found {
			if (st.SeedUID != "" && pvc.Metadata.UID != st.SeedUID) || pvc.Metadata.Labels[coldMigrationAnnotation] != coldStateName(st.ServiceID) || pvc.Spec.StorageClassName != st.TargetClass || pvc.Spec.Resources.Requests["storage"] != st.TargetSize {
				return fmt.Errorf("cold seed ownership/UID mismatch")
			}
			st.SeedUID = pvc.Metadata.UID
		} else {
			if st.SeedUID != "" {
				return fmt.Errorf("recorded cold seed disappeared")
			}
			obj := coldSeedPVC(ns, st)
			if err := c.applyObject(ctx, obj, nil); err != nil {
				return err
			}
			pvc, found, err = c.getPersistentVolumeClaim(ctx, ns, st.SeedName)
			if err != nil || !found {
				return fmt.Errorf("created seed not observable")
			}
			st.SeedUID = pvc.Metadata.UID
		}
		st.Phase = "copying"
		if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
			return err
		}
		// Never copy over an existing recovery cluster, even after lost phase writes.
		_, targetExists, err := c.getCloudNativePGCluster(ctx, ns, st.TargetName)
		if err != nil {
			return err
		}
		if targetExists {
			return fmt.Errorf("refusing seed recopy: recovery cluster already exists")
		}
		s.updateManagedPostgresTransitionProgress(op.ID, "copying fenced PGDATA directly into target storage; source capacity unchanged")
		digest, err := s.copyColdSeed(ctx, c, ns, st, ev, scheduling)
		if err != nil {
			return err
		}
		if err := s.verifyColdSourceIdentity(ctx, c, ns, st); err != nil {
			return err
		}
		after, err := coldSourceEvidenceForState(ctx, c, ns, st)
		if err != nil {
			return err
		}
		if ev.FileDigest != after.FileDigest || ev.ControlDigest != after.ControlDigest || ev.SystemID != after.SystemID {
			return fmt.Errorf("source physical files changed during copy")
		}
		verified, err := verifyColdSeedFiles(ctx, c, ns, st, ev, scheduling)
		if err != nil {
			return err
		}
		if verified.FileDigest != ev.FileDigest || verified.ControlDigest != ev.ControlDigest || verified.SystemID != ev.SystemID {
			detail := ""
			switch {
			case verified.ContentDigest != ev.ContentDigest && verified.MetadataDigest != ev.MetadataDigest:
				detail = "content and metadata"
			case verified.ContentDigest != ev.ContentDigest:
				detail = "file content"
			case verified.MetadataDigest != ev.MetadataDigest:
				detail = coldMetadataMismatchDetail(ev.MetadataEntries, verified.MetadataEntries)
			default:
				detail = "manifest"
			}
			return fmt.Errorf("destination seed physical data differs from fenced source (%s)", detail)
		}
		st.FileDigest, st.StreamDigest, st.Phase = ev.FileDigest, digest, "copied"
		if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
			return err
		}
	}
	if st.Phase != "copied" && st.Phase != "restoring" && st.Phase != "validated" && st.Phase != "cutover" && st.Phase != "complete" {
		return fmt.Errorf("unknown cold migration phase %q", st.Phase)
	}
	pvc, found, err := c.getPersistentVolumeClaim(ctx, ns, st.SeedName)
	if err != nil || !found || pvc.Metadata.UID != st.SeedUID || pvc.Spec.StorageClassName != st.TargetClass {
		return fmt.Errorf("verified seed identity changed")
	}
	s.updateManagedPostgresTransitionProgress(op.ID, "recovering target CNPG cluster from verified destination seed")
	if st.Phase == "copied" {
		st.Phase = "restoring"
		if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
			return err
		}
	}
	if st.DirectBootstrap {
		if err := s.prepareColdPrimaryVolume(ctx, c, ns, st, &rv, scheduling, op.ID); err != nil {
			return err
		}
	}
	if err := s.ensureColdTarget(ctx, c, ns, st, app, pg, scheduling); err != nil {
		return err
	}
	tc, found, err := c.getCloudNativePGCluster(ctx, ns, st.TargetName)
	if err != nil || !found {
		return fmt.Errorf("target recovery cluster unavailable")
	}
	if st.TargetUID == "" {
		st.TargetUID = tc.Metadata.UID
		if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
			return err
		}
	}
	if st.TargetUID != tc.Metadata.UID {
		return fmt.Errorf("target recovery cluster UID changed")
	}
	primary, err := s.waitColdPostgresPrimary(ctx, c, ns, st.TargetName, op.ID, pg)
	if err != nil {
		return err
	}
	tc, _, err = c.getCloudNativePGCluster(ctx, ns, st.TargetName)
	if err != nil {
		return err
	}
	if tc.Status.SystemID == "" || tc.Status.SystemID != st.SystemID {
		return fmt.Errorf("target PostgreSQL system ID differs from source pg_control")
	}
	pod, found, err := c.getPod(ctx, ns, primary)
	if err != nil || !found || pod.Spec.NodeName != st.TargetNode {
		return fmt.Errorf("recovered primary is not on the requested destination node")
	}
	if err := s.ensureManagedPostgresLifecycleOperationOwned(op); err != nil {
		return err
	}
	if err := s.restoreColdTargetHA(ctx, c, ns, st, app, &pg, scheduling, op.ID); err != nil {
		return err
	}
	if !alreadySelected {
		// A resumed bootstrap must not promote a copy if someone restarted or
		// changed the retained source while this operation was interrupted.
		if err := s.verifyColdSourceIdentity(ctx, c, ns, st); err != nil {
			return err
		}
		evidence, err := coldSourceEvidenceForState(ctx, c, ns, st)
		if err != nil {
			return err
		}
		if evidence.SystemID != st.SystemID || evidence.ControlDigest != st.ControlDigest || evidence.FileDigest != st.FileDigest {
			return fmt.Errorf("retained source changed after verified copy; refusing cutover")
		}
	}
	if st.Phase == "restoring" {
		st.Phase = "validated"
		if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
			return err
		}
	}
	// Commit the chosen cluster before its Service is reconciled. Subsequent
	// releases/configuration render the same stable hostname and target selector.
	if _, err := s.Store.CommitColdPostgresTarget(op, st.SourceSpecHash, pg); err != nil {
		return err
	}
	st.Phase = "cutover"
	if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
		return err
	}
	fresh, err := s.Store.GetApp(app.ID)
	if err != nil {
		return err
	}
	// Database cutover must not reconcile the consumer's Deployment or adopt
	// unrelated app/Cluster drift. The subsequent app move owns its rollout.
	if err := s.ensureManagedPostgresLifecycleOperationOwned(op); err != nil {
		return err
	}
	if err := switchColdStableService(ctx, c, ns, st); err != nil {
		return err
	}
	// The stable application Service must select the exact validated primary.
	ip, found, err := c.getPodIP(ctx, ns, primary)
	if err != nil || !found {
		return fmt.Errorf("target primary address unavailable")
	}
	if err := s.waitColdStableEndpoint(ctx, st.Endpoint+"."+ns+".svc.cluster.local", ip, pg); err != nil {
		return fmt.Errorf("stable database endpoint cutover not verified: %w", err)
	}
	st.Phase = "complete"
	if err := saveColdState(ctx, c, ns, st, &rv); err != nil {
		return err
	}
	if st.OfflineSource {
		if err := deleteColdPod(ctx, c, ns, st.SourceReader, coldStateName(st.ServiceID)); err != nil {
			return err
		}
	}
	_, err = s.Store.CompleteManagedOperationGuarded(op, nil, "", "verified cold database migration to "+st.TargetRuntime, &fresh.Spec, nil, nil)
	return err
}

func switchColdStableService(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState) error {
	apiPath := "/api/v1/namespaces/" + url.PathEscape(ns) + "/services/" + url.PathEscape(st.Endpoint)
	live, found, err := c.getRawObject(ctx, apiPath)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("stable database Service missing; refusing to create a replacement")
	}
	m := normalizeKubeMap(live["metadata"])
	uid, rv := objectStringField(m, "uid"), objectStringField(m, "resourceVersion")
	selector := normalizeKubeMap(normalizeKubeMap(live["spec"])["selector"])
	want := map[string]string{"cnpg.io/cluster": st.TargetName, "cnpg.io/instanceRole": "primary"}
	if uid == "" || rv == "" || len(selector) != 2 || selector["cnpg.io/instanceRole"] != "primary" {
		return fmt.Errorf("stable database Service identity/selector is not an identified CNPG primary")
	}
	if selector["cnpg.io/cluster"] == st.TargetName {
		return nil
	}
	if selector["cnpg.io/cluster"] != st.SourceName {
		return fmt.Errorf("stable database Service selects an unrelated cluster")
	}
	patch := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": uid},
		{"op": "test", "path": "/metadata/resourceVersion", "value": rv},
		{"op": "test", "path": "/spec/selector", "value": selector},
		{"op": "replace", "path": "/spec/selector", "value": want},
	}
	_, err = c.doRequest(ctx, http.MethodPatch, apiPath, "application/json-patch+json", patch, nil)
	return err
}

func coldMetadataMismatchDetail(source, target []coldMetadataEntry) string {
	byPath := make(map[string]coldMetadataEntry, len(source))
	for _, entry := range source {
		byPath[entry.Path] = entry
	}
	for _, entry := range target {
		want, ok := byPath[entry.Path]
		if !ok {
			return fmt.Sprintf("unexpected target entry %s", entry.Path)
		}
		if want.Mode != entry.Mode || want.UID != entry.UID || want.GID != entry.GID || want.Size != entry.Size || want.Link != entry.Link {
			return fmt.Sprintf("metadata %s source(mode=%o uid=%d gid=%d size=%d link=%q) target(mode=%o uid=%d gid=%d size=%d link=%q)", entry.Path, want.Mode, want.UID, want.GID, want.Size, want.Link, entry.Mode, entry.UID, entry.GID, entry.Size, entry.Link)
		}
		delete(byPath, entry.Path)
	}
	for path := range byPath {
		return "missing target entry " + path
	}
	return "metadata digest"
}

func (s *Service) verifyColdSourceIdentity(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState) error {
	cluster, found, err := c.getCloudNativePGCluster(ctx, ns, st.SourceName)
	if err != nil {
		return err
	}
	if !found || cluster.Metadata.UID != st.SourceUID || cluster.Status.CurrentPrimary != st.SourcePVC {
		return fmt.Errorf("source cluster identity changed")
	}
	pvc, found, err := c.getPersistentVolumeClaim(ctx, ns, st.SourcePVC)
	if err != nil {
		return err
	}
	if !found || pvc.Metadata.UID != st.SourcePVCUID || pvc.Spec.VolumeName != st.SourcePV {
		return fmt.Errorf("source PVC/PV identity changed")
	}
	if st.OfflineSource {
		if cluster.Metadata.Annotations[coldReconciliationAnnotation] == coldReconciliationDisabled {
			return nil // The stronger hibernation/reader gates run before every read.
		}
		pod, found, err := c.getPod(ctx, ns, st.SourcePVC)
		if err != nil || !found || pod.ObservedUID != st.SourcePodUID || !coldPrimaryUnstarted(pod) || !coldClusterOwnsPod(cluster, pod) {
			return fmt.Errorf("offline primary started or changed before hibernation")
		}
		return nil
	}
	if st.Phase == "planned" || st.Phase == "copying" || st.Phase == "verified" {
		pod, found, err := c.getPod(ctx, ns, st.SourcePVC)
		if err != nil {
			return err
		}
		if !found || pod.ObservedUID != st.SourcePodUID || pod.Spec.NodeName != st.SourceNode || pod.Metadata.DeletionTimestamp != "" {
			return fmt.Errorf("source Pod identity changed")
		}
		matchesImage := false
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == "postgres" {
				matchesImage = strings.TrimPrefix(cs.ImageID, "docker-pullable://") == st.SourceImageID
			}
		}
		if !matchesImage {
			return fmt.Errorf("source PostgreSQL binary changed")
		}
	}
	return nil
}
func patchColdSourceFence(ctx context.Context, c *kubeClient, ns string, cluster kubeCloudNativePGCluster, plan string) error {
	if cluster.Metadata.UID == "" || cluster.Metadata.ResourceVersion == "" {
		return fmt.Errorf("missing source fencing preconditions")
	}
	if other := cluster.Metadata.Annotations[coldMigrationAnnotation]; other != "" && other != plan {
		return fmt.Errorf("another cold migration owns the source")
	}
	body := map[string]any{"metadata": map[string]any{"uid": cluster.Metadata.UID, "resourceVersion": cluster.Metadata.ResourceVersion, "annotations": map[string]string{"cnpg.io/fencedInstances": `["*"]`, coldMigrationAnnotation: plan}}}
	_, err := c.doRequest(ctx, http.MethodPatch, cloudNativePGClusterAPIPath(ns, cluster.Metadata.Name), "application/merge-patch+json", body, nil)
	return err
}
func coldSeedPVC(ns string, st *coldPostgresState) map[string]any {
	// Do not inherit cnpg.io/cluster or node-serial labels: the seed is not an
	// instance of the source and must never be discovered or adopted by it.
	return map[string]any{"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": map[string]any{"name": st.SeedName, "namespace": ns, "labels": map[string]string{coldMigrationAnnotation: coldStateName(st.ServiceID), "cnpg.io/pvcRole": "PG_DATA"}}, "spec": map[string]any{"accessModes": []string{"ReadWriteOnce"}, "storageClassName": st.TargetClass, "resources": map[string]any{"requests": map[string]string{"storage": st.TargetSize}}}}
}
func (s *Service) copyColdSeed(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, ev coldFileEvidence, scheduling runtimepkg.SchedulingConstraints) (string, error) {
	if s.Config.PostgresColdDirectEnabled {
		return s.copyColdSeedDirect(ctx, c, ns, st, ev, scheduling)
	}
	return s.copyColdSeedLegacy(ctx, c, ns, st, ev, scheduling)
}

// Changing transport is a release decision, never an on-error fallback after
// an authenticated receiver might have already started writing its claim.
func (s *Service) copyColdSeedLegacy(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, ev coldFileEvidence, scheduling runtimepkg.SchedulingConstraints) (string, error) {
	names := movableRWOMigrationResourceNames(model.App{ID: st.ServiceID}, st.SeedName)
	// Only the exact isolated receiver may be replaced before activation.
	if err := deleteColdPod(ctx, c, ns, names.targetPod, coldStateName(st.ServiceID)); err != nil {
		return "", err
	}
	obj := buildMovableRWOTargetPod(ns, names.targetPod, names.labels, st.SeedName, ".", scheduling)
	m := normalizeKubeMap(obj["metadata"])
	labels := normalizeKubeMap(m["labels"])
	labels[coldMigrationAnnotation] = coldStateName(st.ServiceID)
	m["labels"] = labels
	obj["metadata"] = m
	spec := normalizeKubeMap(obj["spec"])
	spec["automountServiceAccountToken"] = false
	obj["spec"] = spec
	if err := c.applyObject(ctx, obj, nil); err != nil {
		return "", err
	}
	defer deleteColdPod(context.Background(), c, ns, names.targetPod, coldStateName(st.ServiceID))
	if err := waitForMovableRWOPodReady(ctx, c, ns, names.targetPod, 5*time.Minute); err != nil {
		return "", err
	}
	ip, found, err := c.getPodIP(ctx, ns, names.targetPod)
	if err != nil || !found || ip == "" {
		return "", fmt.Errorf("target receiver address unavailable")
	}
	sourcePod := st.SourcePVC
	if st.OfflineSource {
		if err := verifyColdOfflineQuiesced(ctx, c, ns, st); err != nil {
			return "", err
		}
		if err := verifyColdOfflineReader(ctx, c, ns, st); err != nil {
			return "", err
		}
		sourcePod = st.SourceReader
	}
	digest, err := execColdPostgresTar(ctx, c, ns, sourcePod, ev.DataPath, ip)
	if err != nil {
		return "", err
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, names.targetPod, 10*time.Minute); err != nil {
		return "", err
	}
	targetDigest, err := movableRWOTransferDigest(ctx, c, ns, names.targetPod, "receiver")
	if err != nil {
		return "", err
	}
	if digest != targetDigest {
		return "", fmt.Errorf("cold stream digest mismatch")
	}
	return digest, nil
}

func (s *Service) copyColdSeedDirect(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, ev coldFileEvidence, scheduling runtimepkg.SchedulingConstraints) (string, error) {
	return s.copyColdSeedDirectFrom(ctx, c, ns, ns, st, ev, scheduling)
}

func (s *Service) copyColdSeedDirectFrom(ctx context.Context, c *kubeClient, sourceNS, ns string, st *coldPostgresState, ev coldFileEvidence, scheduling runtimepkg.SchedulingConstraints) (string, error) {
	names := movableRWOMigrationResourceNames(model.App{ID: st.ServiceID}, st.SeedName)
	plan := coldStateName(st.ServiceID)
	claim, found, err := c.getPersistentVolumeClaim(ctx, ns, st.SeedName)
	if err != nil || !found || st.SeedUID == "" || claim.Metadata.UID != st.SeedUID || claim.Metadata.Labels[coldMigrationAnnotation] != plan {
		return "", fmt.Errorf("cold receive claim identity changed")
	}
	// Only the exact isolated receiver may be replaced before activation.
	if err := deleteColdPod(ctx, c, ns, names.targetPod, plan); err != nil {
		return "", err
	}
	grant, cert, key, err := makeColdDirectGrant(ev, time.Now())
	if err != nil {
		return "", err
	}
	secret, secretUID, err := createColdDirectSecret(ctx, c, ns, plan, grant, cert, key)
	if err != nil {
		return "", err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = c.deleteObjectWithUID(cleanup, "/api/v1/namespaces/"+url.PathEscape(ns)+"/secrets/"+url.PathEscape(secret), secretUID)
	}()
	obj := coldDirectReceiver(ns, names.targetPod, secret, st, scheduling)
	podPath := "/api/v1/namespaces/" + url.PathEscape(ns) + "/pods"
	var created kubePod
	if _, err := c.doRequest(ctx, http.MethodPost, podPath, "application/json", obj, &created); err != nil {
		return "", err
	}
	if created.ObservedUID == "" {
		return "", fmt.Errorf("target receiver Pod creation was not acknowledged")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = c.deleteObjectWithUID(cleanup, podPath+"/"+url.PathEscape(names.targetPod), created.ObservedUID)
	}()
	if err := waitForMovableRWOPodReady(ctx, c, ns, names.targetPod, 5*time.Minute); err != nil {
		return "", err
	}
	ip, found, err := c.getPodIP(ctx, ns, names.targetPod)
	if err != nil || !found || ip == "" {
		return "", fmt.Errorf("target receiver address unavailable")
	}
	receiver, found, err := c.getPod(ctx, ns, names.targetPod)
	if err != nil || !found || receiver.ObservedUID != created.ObservedUID || receiver.Metadata.DeletionTimestamp != "" {
		return "", fmt.Errorf("target receiver Pod identity changed")
	}
	sourcePod := st.SourcePVC
	if st.OfflineSource {
		if err := verifyColdOfflineQuiesced(ctx, c, sourceNS, st); err != nil {
			return "", err
		}
		if err := verifyColdOfflineReader(ctx, c, sourceNS, st); err != nil {
			return "", err
		}
		sourcePod = st.SourceReader
	}
	source, found, err := c.getPod(ctx, sourceNS, sourcePod)
	if err != nil || !found || source.ObservedUID == "" || source.Metadata.DeletionTimestamp != "" ||
		(st.OfflineSource && source.ObservedUID != st.SourceReaderUID) {
		return "", fmt.Errorf("cold sender Pod identity unavailable")
	}
	if !st.OfflineSource && !coldSourcePodOwned(source, st.SourceUID) {
		return "", fmt.Errorf("cold sender is not owned by the fenced source")
	}
	if !st.OfflineSource && source.ObservedUID != st.SourcePodUID {
		return "", fmt.Errorf("cold sender Pod differs from the original fenced primary")
	}
	digest, err := execColdDirectSender(ctx, c, sourceNS, sourcePod, ev.DataPath, ip, grant, st.OfflineSource)
	if err != nil {
		return "", err
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, names.targetPod, 10*time.Minute); err != nil {
		return "", err
	}
	receiver, found, err = c.getPod(ctx, ns, names.targetPod)
	if err != nil || !found || receiver.ObservedUID != created.ObservedUID {
		return "", fmt.Errorf("target receiver identity changed before digest verification")
	}
	targetDigest, err := movableRWOTransferDigest(ctx, c, ns, names.targetPod, "receiver")
	if err != nil {
		return "", err
	}
	if digest != targetDigest {
		return "", fmt.Errorf("cold stream digest mismatch")
	}
	receiver, found, err = c.getPod(ctx, ns, names.targetPod)
	if err != nil || !found || receiver.ObservedUID != created.ObservedUID {
		return "", fmt.Errorf("target receiver identity changed while reading digest")
	}
	sender, found, err := c.getPod(ctx, sourceNS, sourcePod)
	if err != nil || !found || sender.ObservedUID != source.ObservedUID {
		return "", fmt.Errorf("cold sender identity changed during copy")
	}
	claim, found, err = c.getPersistentVolumeClaim(ctx, ns, st.SeedName)
	if err != nil || !found || claim.Metadata.UID != st.SeedUID {
		return "", fmt.Errorf("cold receive claim identity changed during copy")
	}
	return digest, nil
}

func coldSourcePodOwned(pod kubePod, uid string) bool {
	for _, owner := range pod.ObservedOwnerReferences {
		if uid != "" && owner.UID == uid && owner.Controller && owner.Kind == "Cluster" && owner.APIVersion == runtimepkg.CloudNativePGAPIVersion {
			return true
		}
	}
	return false
}
func deleteColdPod(ctx context.Context, c *kubeClient, ns, name, plan string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	p, found, err := c.getPod(ctx, ns, name)
	if err != nil || !found {
		return err
	}
	if p.Metadata.Labels[coldMigrationAnnotation] != plan || p.ObservedUID == "" {
		return fmt.Errorf("refusing to delete unowned cold transfer Pod")
	}
	// Normal graceful deletion with UID precondition. Never force-delete a
	// data-mounting Pod while using API disappearance as proof of stopped I/O.
	if err := c.deleteObjectWithUID(ctx, "/api/v1/namespaces/"+url.PathEscape(ns)+"/pods/"+url.PathEscape(name), p.ObservedUID); err != nil {
		return err
	}
	return waitForMovableRWOPodDeleted(ctx, c, ns, name)
}
func verifyColdSeedFiles(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, source coldFileEvidence, scheduling runtimepkg.SchedulingConstraints) (coldFileEvidence, error) {
	var ev coldFileEvidence
	name := st.SeedName + "-verify"
	plan := coldStateName(st.ServiceID)
	if err := deleteColdPod(ctx, c, ns, name, plan); err != nil {
		return ev, err
	}
	obj := movableRWOPodObject(ns, name, map[string]string{coldMigrationAnnotation: plan}, map[string]any{"restartPolicy": "Never", "automountServiceAccountToken": false, "containers": []map[string]any{{"name": "verify", "image": st.Image, "command": []string{"python3", "-c", coldProbeProgram, "seed", path.Join("/seed", path.Base(source.DataPath))}, "securityContext": map[string]any{"runAsUser": source.UID, "runAsGroup": source.GID, "allowPrivilegeEscalation": false}, "volumeMounts": []map[string]any{{"name": "seed", "mountPath": "/seed", "readOnly": true}}}}, "volumes": []map[string]any{{"name": "seed", "persistentVolumeClaim": map[string]any{"claimName": st.SeedName, "readOnly": true}}}})
	ps := normalizeKubeMap(obj["spec"])
	applyMovableRWOScheduling(ps, scheduling)
	obj["spec"] = ps
	if err := c.applyObject(ctx, obj, nil); err != nil {
		return ev, err
	}
	if err := waitForMovableRWOPodSucceeded(ctx, c, ns, name, 5*time.Minute); err != nil {
		return ev, err
	}
	ev, err := readColdSeedEvidence(ctx, c, ns, name)
	if err != nil {
		// Keep the owned, read-only verifier for diagnosis. The next attempt
		// replaces only this exact Pod using its UID precondition.
		return ev, err
	}
	if err := deleteColdPod(context.Background(), c, ns, name, plan); err != nil {
		return ev, err
	}
	return ev, nil
}

func readColdSeedEvidence(ctx context.Context, c *kubeClient, ns, name string) (coldFileEvidence, error) {
	var ev coldFileEvidence
	// This is one structured receipt, not a diagnostic log tail. CRI splits
	// long JSON lines into records, so tailLines can discard its beginning.
	logs, found, err := c.getPodLogs(ctx, ns, name, "verify", false, 0)
	if err != nil || !found {
		return ev, fmt.Errorf("seed verification receipt unavailable for %s/%s: %v", ns, name, err)
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(logs)), &ev); err != nil {
		return ev, fmt.Errorf("invalid seed verification receipt for %s/%s (%d bytes; verifier retained): %w", ns, name, len(logs), err)
	}
	return ev, nil
}
func (s *Service) ensureColdTarget(ctx context.Context, c *kubeClient, ns string, st *coldPostgresState, app model.App, pg model.AppPostgresSpec, scheduling runtimepkg.SchedulingConstraints) error {
	if st.FileDigest == "" || st.SystemID == "" || (!st.DirectBootstrap && st.SeedUID == "") {
		return fmt.Errorf("recovery bootstrap requires durable copy evidence")
	}
	if st.DirectBootstrap && (!st.PrimaryPrepared || st.PrimaryPVCUID == "") {
		return fmt.Errorf("direct bootstrap requires a verified destination primary volume")
	}
	current, found, err := c.getCloudNativePGCluster(ctx, ns, st.TargetName)
	if err != nil {
		return err
	}
	if found {
		if current.Metadata.Annotations[coldMigrationAnnotation] != coldStateName(st.ServiceID) || (st.TargetUID != "" && st.TargetUID != current.Metadata.UID) {
			return fmt.Errorf("target cluster ownership changed")
		}
		if current.Spec.Storage.StorageClass != st.TargetClass {
			return fmt.Errorf("target cluster storage class changed")
		}
		return nil
	}
	if st.TargetUID != "" {
		return fmt.Errorf("recorded target disappeared; refusing new bootstrap")
	}
	pg.Instances, pg.SynchronousReplicas, pg.FailoverTargetRuntimeID = 1, 0, ""
	targetApp, err := appWithBackingServicePostgres(st.ServiceID, app, pg)
	if err != nil {
		return err
	}
	placements := map[string][]runtimepkg.SchedulingConstraints{st.TargetName: {scheduling}}
	objects := runtimepkg.BuildManagedAppChildObjectsWithPlacements(targetApp, runtimepkg.SchedulingConstraints{}, placements, nil)
	for _, obj := range objects {
		if objectStringField(obj, "kind") != "Cluster" || objectStringField(normalizeKubeMap(obj["metadata"]), "name") != st.TargetName {
			continue
		}
		spec := normalizeKubeMap(obj["spec"])
		cred := runtimepkg.ManagedPostgresCredentialSecretName(st.ServiceID, app.ID, pg)
		// Keep the core API group explicit. CNPG's defaulting round trip can
		// serialize an omitted group as null, which its CRD rejects.
		if st.DirectBootstrap {
			// CNPG's documented orphan-PVC restoration adopts the verified
			// primary claim and restores serial/primary status before bootstrap.
			// No CSI clone or snapshot capability is required. A fallback initdb
			// also refuses a nonempty PGDATA rather than replacing its data.
			spec["bootstrap"] = map[string]any{"initdb": map[string]any{"database": pg.Database, "owner": pg.User, "secret": map[string]string{"name": cred}}}
		} else {
			spec["bootstrap"] = map[string]any{"recovery": map[string]any{"database": pg.Database, "owner": pg.User, "secret": map[string]string{"name": cred}, "volumeSnapshots": map[string]any{"storage": map[string]string{"apiGroup": "", "kind": "PersistentVolumeClaim", "name": st.SeedName}}}}
		}
		spec["storage"] = map[string]any{"size": st.TargetSize, "storageClass": st.TargetClass, "resizeInUseVolumes": true}
		obj["spec"] = spec
		m := normalizeKubeMap(obj["metadata"])
		annotations := normalizeKubeMap(m["annotations"])
		annotations[coldMigrationAnnotation] = coldStateName(st.ServiceID)
		m["annotations"] = annotations
		obj["metadata"] = m
		// Only CNPG and the existing service-owned credential are involved. No app
		// Service or Deployment is applied before recovery validation.
		return c.applyObject(ctx, obj, nil)
	}
	return fmt.Errorf("target CNPG object not rendered for exact service")
}
func (s *Service) waitColdPostgresPrimary(ctx context.Context, c *kubeClient, ns, name, opID string, pg model.AppPostgresSpec) (string, error) {
	for {
		if err := s.ensureOperationStillActive(opID); err != nil {
			return "", err
		}
		cluster, found, err := c.getCloudNativePGCluster(ctx, ns, name)
		if err != nil {
			return "", err
		}
		if found && cluster.Status.CurrentPrimary != "" && cluster.Status.ReadyInstances >= 1 {
			_, err := s.waitForManagedPostgresPrimary(ctx, c, ns, name, cluster.Status.CurrentPrimary, opID, pg)
			return cluster.Status.CurrentPrimary, err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// Wait for the instance manager's acknowledgement, not just a desired annotation.
func waitColdSourceEvidence(ctx context.Context, c *kubeClient, ns, pod string) (coldFileEvidence, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	for {
		ev, err := coldSourceEvidence(ctx, c, ns, pod)
		if err == nil {
			return ev, nil
		}
		if !coldSourceFencePending(err) {
			return ev, err
		}
		select {
		case <-ctx.Done():
			return ev, fmt.Errorf("wait for source fencing: %w", err)
		case <-time.After(2 * time.Second):
		}
	}
}

// Only the source probe's explicit temporary exit permits continued waiting.
// Transport failures and incomplete receipts cannot establish a stopped writer.
func coldSourceFencePending(err error) bool {
	var exit kubeexec.ExitError
	return errors.As(err, &exit) && exit.Exited() && exit.ExitStatus() == 75
}
func (s *Service) waitColdStableEndpoint(ctx context.Context, host, ip string, pg model.AppPostgresSpec) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		err := s.probeManagedPostgresPrimarySQL(ctx, host, ip, pg)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %v", ctx.Err(), err)
		case <-time.After(2 * time.Second):
		}
	}
}
