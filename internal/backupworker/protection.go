package backupworker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	corev1 "k8s.io/api/core/v1"
)

// A policy always records a concrete engine before durable queue selection.
// Omitted requirements are supported for legacy clients and stored policies.
func ResolveEngine(t model.BackupTarget, engine string, remote bool) (model.BackupTarget, string, error) {
	t = model.NormalizeBackupTarget(t)
	engine = strings.ToLower(strings.TrimSpace(engine))
	if engine == "" {
		engine = t.Engine
	}
	switch t.ProtectionRequirement {
	case model.BackupOnlineSnapshot:
		if engine != "" && engine != model.BackupEngineLonghornSnapshot {
			return t, "", errors.New("online_snapshot requires longhorn-snapshot")
		}
		engine = model.BackupEngineLonghornSnapshot
	case model.BackupOfflineFiles:
		if t.Type != model.BackupTargetPersistentStorage || engine != "" && engine != model.BackupEngineFileArchive {
			return t, "", errors.New("offline_files requires a file archive")
		}
		engine = model.BackupEngineFileArchive
	case "":
	default:
		return t, "", errors.New("unknown protection requirement")
	}
	if t.Type != model.BackupTargetPersistentStorage {
		return ResolveDatabaseEngine(t, engine, remote)
	}
	switch engine {
	case model.BackupEngineLonghornSnapshot:
		t.RemoteSnapshotRequired = true
		t.ProtectionRequirement = model.BackupOnlineSnapshot
	case "", model.BackupEngineFileArchive, model.BackupEngineLogicalPGDump:
		if remote || t.RemoteSnapshotRequired {
			return t, "", errors.New("remote_snapshot_required requires longhorn-snapshot")
		}
		engine = model.BackupEngineFileArchive
	default:
		return t, "", errors.New("unsupported backup engine")
	}
	t.Engine = engine
	return t, engine, nil
}

type ProtectionError struct{ Reason model.BackupBlocker }

func (e *ProtectionError) Error() string { return e.Reason.Code + ": " + e.Reason.Message }
func Block(code, message, next string) error {
	return &ProtectionError{model.BackupBlocker{Code: code, Message: message, NextStep: next, ObservedAt: time.Now().UTC()}}
}

func sourceUnverified() error {
	return Block("backup_source_unverified", "The current dedicated volume and its owner could not be verified.", "Check the bound claim, storage driver and active volume identity.")
}

func SourceChanged() error {
	return Block("backup_source_changed", "The protected source changed since enrollment.", "Review the new volume and create a new policy before restarting backups.")
}

func SnapshotUnsupported() error {
	return Block("backup_snapshot_unsupported", "Online protection is unavailable for this storage.", "Keep the existing volume and review its snapshot capability.")
}

func ServiceSnapshotsEnabled() bool {
	return LonghornBackupEnabled() && strings.EqualFold(getenv("FUGUE_BACKUP_SERVICE_SNAPSHOTS"), "true")
}

// The storage class alone is not proof of ownership. Limit the initial
// rollout to the app's own rendered, single-claim Longhorn volume.
func ServiceSnapshotCandidate(app model.App) bool {
	ps := app.Spec.PersistentStorage
	if ps == nil || app.Spec.Workspace != nil || ps.CapacityManaged() || app.Spec.Failover != nil || model.AppSpecVolumeReplicationEnabled(app.Spec) || ps.ClaimName != "" || ps.SharedSubPath != "" || ps.WriterPolicy == model.AppStorageWriterPolicyAllowOverlap || app.ID == "" || app.ProjectID == "" || app.TenantID == "" || app.Spec.RuntimeID == "" {
		return false
	}
	return (ps.Mode == model.AppPersistentStorageModeMovableRWO || ps.Mode == model.AppPersistentStorageModeDedicatedPVC) &&
		ps.StorageClassName == model.AppStorageClassFugueLonghornRWO && app.Spec.Replicas <= 1 &&
		(app.Status.CurrentRuntimeID == "" || app.Status.CurrentRuntimeID == app.Spec.RuntimeID)
}

type serviceSource struct {
	claim     string
	pvcUID    string
	pvUID     string
	volume    string
	volumeUID string
	id        string
	revision  string
}

func identity(parts ...string) string {
	b, _ := json.Marshal(parts)
	digest := sha256.Sum256(b)
	return hex.EncodeToString(digest[:])
}

func serviceSourceFor(ctx context.Context, client LonghornClient, app model.App, t model.BackupTarget) (serviceSource, error) {
	var src serviceSource
	if !ServiceSnapshotsEnabled() || !ServiceSnapshotCandidate(app) {
		return src, SnapshotUnsupported()
	}
	if t.Type != model.BackupTargetPersistentStorage || t.AppID != app.ID || t.ProjectID != app.ProjectID || t.TenantID != app.TenantID || t.RuntimeID != app.Spec.RuntimeID {
		return src, sourceUnverified()
	}
	ns := runtime.NamespaceForTenant(app.TenantID)
	src.claim = runtime.PersistentStoragePVCName(app, *app.Spec.PersistentStorage)
	var claims corev1.PersistentVolumeClaimList
	query := url.Values{"fieldSelector": {"metadata.name=" + src.claim}, "limit": {"2"}}
	if err := client.GetJSON(ctx, "/api/v1/namespaces/"+url.PathEscape(ns)+"/persistentvolumeclaims?"+query.Encode(), &claims); err != nil || len(claims.Items) != 1 || claims.Continue != "" {
		return src, sourceUnverified()
	}
	claim := claims.Items[0]
	if claim.UID == "" || claim.Name != src.claim || claim.Namespace != ns || claim.DeletionTimestamp != nil ||
		claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName == "" || claim.Spec.StorageClassName == nil ||
		*claim.Spec.StorageClassName != app.Spec.PersistentStorage.StorageClassName || len(claim.Spec.AccessModes) != 1 ||
		(claim.Spec.AccessModes[0] != corev1.ReadWriteOnce && claim.Spec.AccessModes[0] != corev1.ReadWriteOncePod) ||
		claim.Labels[runtime.FugueLabelManagedBy] != runtime.FugueLabelManagedByValue ||
		claim.Labels[runtime.FugueLabelAppID] != app.ID || claim.Labels[runtime.FugueLabelTenantID] != app.TenantID ||
		claim.Labels[runtime.FugueLabelProjectID] != app.ProjectID {
		return src, sourceUnverified()
	}
	var pv corev1.PersistentVolume
	if err := client.GetJSON(ctx, "/api/v1/persistentvolumes/"+url.PathEscape(claim.Spec.VolumeName), &pv); err != nil {
		return src, sourceUnverified()
	}
	ref, csi := pv.Spec.ClaimRef, pv.Spec.CSI
	if pv.UID == "" || pv.Name != claim.Spec.VolumeName || pv.DeletionTimestamp != nil || pv.Status.Phase != corev1.VolumeBound ||
		ref == nil || ref.Namespace != ns || ref.Name != src.claim || ref.UID != claim.UID || pv.Spec.StorageClassName != *claim.Spec.StorageClassName ||
		csi == nil || csi.Driver != "driver.longhorn.io" || !longhornRecoveryResourceName.MatchString(csi.VolumeHandle) {
		return src, sourceUnverified()
	}
	src.volume = csi.VolumeHandle
	src.pvcUID, src.pvUID = string(claim.UID), string(pv.UID)
	lhNS := firstNonEmptyString(getenv(LonghornBackupNamespaceEnv), "longhorn-system")
	vol, err := GetLonghornObject(ctx, client, lhNS, "volumes", src.volume)
	if err != nil {
		return src, sourceUnverified()
	}
	meta, _ := vol["metadata"].(map[string]any)
	spec, _ := vol["spec"].(map[string]any)
	status, _ := vol["status"].(map[string]any)
	kube, _ := status["kubernetesStatus"].(map[string]any)
	src.volumeUID = longhornStringValue(meta["uid"])
	if src.volumeUID == "" || meta["name"] != src.volume || meta["deletionTimestamp"] != nil ||
		spec["accessMode"] != "rwo" || spec["backupTargetName"] != firstNonEmptyString(getenv(longhornBackupTargetEnv), "default") ||
		kube["pvName"] != pv.Name || kube["namespace"] != ns || kube["pvcName"] != claim.Name || status["restoreRequired"] != false || status["robustness"] == "faulted" {
		return src, sourceUnverified()
	}
	// RWO permits multiple Pods on one node. Check the consumers recorded
	// by the driver as well as the claim ownership labels.
	values, ok := kube["workloadsStatus"].([]any)
	if !ok && kube["workloadsStatus"] != nil || len(values) > 1 || len(values) == 0 && status["state"] != "detached" {
		return src, sourceUnverified()
	}
	for _, v := range values {
		workload, _ := v.(map[string]any)
		name := longhornStringValue(workload["workloadName"])
		expected := runtime.RuntimeAppResourceName(app)
		switch workload["workloadType"] {
		case "Deployment", "StatefulSet":
			if name != expected {
				return src, sourceUnverified()
			}
		case "ReplicaSet":
			if !strings.HasPrefix(name, expected+"-") || strings.Contains(strings.TrimPrefix(name, expected+"-"), "-") {
				return src, sourceUnverified()
			}
		default:
			return src, sourceUnverified()
		}
	}
	src.id = identity(app.TenantID, app.ProjectID, app.ID, t.Type)
	src.revision = identity(src.id, t.RuntimeID, src.claim, src.pvcUID, src.pvUID, src.volume, src.volumeUID)
	if (t.SourceID != "" && t.SourceID != src.id) || (t.SourceRevision != "" && t.SourceRevision != src.revision) {
		return src, SourceChanged()
	}
	return src, nil
}

// EnrollService binds the policy and all queued retries to one incarnation.
// A rename, reschedule or stale caller cannot select an arbitrary host path.
func (e LonghornEngine) EnrollService(ctx context.Context, app model.App, t model.BackupTarget, backend model.BackupBackend) (model.BackupTarget, error) {
	if !ServiceSnapshotsEnabled() || e.NewClient == nil {
		return t, SnapshotUnsupported()
	}
	client, err := e.NewClient()
	if err != nil {
		return t, sourceUnverified()
	}
	defer client.CloseIdleConnections()
	src, err := serviceSourceFor(ctx, client, app, t)
	if err != nil {
		return t, err
	}
	ns := firstNonEmptyString(getenv(LonghornBackupNamespaceEnv), "longhorn-system")
	repository, err := GetLonghornObject(ctx, client, ns, "backuptargets", firstNonEmptyString(getenv(longhornBackupTargetEnv), "default"))
	if err != nil {
		return t, RepositoryUnavailable()
	}
	spec, _ := repository["spec"].(map[string]any)
	status, _ := repository["status"].(map[string]any)
	if !boolValue(status["available"]) || !matchesServiceRepository(backend, longhornStringValue(spec["backupTargetURL"])) {
		return t, RepositoryUnavailable()
	}
	t.SourceID, t.SourceRevision = src.id, src.revision
	return t, nil
}

func RepositoryUnavailable() error {
	return Block("backup_repository_unavailable", "The authorized remote repository could not be verified.", "Review the backup destination and its availability.")
}

func (src serviceSource) annotations() map[string]string {
	return map[string]string{"fugue.pro/source-revision": src.revision, "fugue.pro/claim": src.claim,
		"fugue.pro/claim-uid": src.pvcUID, "fugue.pro/pv-uid": src.pvUID, "fugue.pro/volume-uid": src.volumeUID}
}

// Bind a completed backup to the immutable enrollment, even after a PVC
// has disappeared. A name or a backup-run label alone cannot prove this.
func recordedServiceSource(t model.BackupTarget, volume string, remote map[string]any) (serviceSource, error) {
	meta, _ := remote["metadata"].(map[string]any)
	a, _ := meta["annotations"].(map[string]any)
	src := serviceSource{claim: longhornStringValue(a["fugue.pro/claim"]), pvcUID: longhornStringValue(a["fugue.pro/claim-uid"]),
		pvUID: longhornStringValue(a["fugue.pro/pv-uid"]), volume: volume, volumeUID: longhornStringValue(a["fugue.pro/volume-uid"])}
	src.id = identity(t.TenantID, t.ProjectID, t.AppID, t.Type)
	src.revision = identity(src.id, t.RuntimeID, src.claim, src.pvcUID, src.pvUID, volume, src.volumeUID)
	if src.claim == "" || src.pvcUID == "" || src.pvUID == "" || src.volumeUID == "" || src.id != t.SourceID ||
		src.revision != t.SourceRevision || a["fugue.pro/source-revision"] != src.revision {
		return serviceSource{}, sourceUnverified()
	}
	return src, nil
}

func (src serviceSource) bindManifest(m *model.BackupManifest) {
	delete(m.Metadata, "wal_required")
	m.ArtifactID = "backup_artifact_" + identity(m.RunID, src.revision)[:28]
	m.Metadata["consistency"] = "crash_consistent"
	m.Metadata["manifest_version"] = "2"
	m.Metadata["source_scope"] = "service_volume"
	m.Metadata["source_pvc_uid"] = src.pvcUID
	m.Metadata["source_pv_uid"] = src.pvUID
	m.Metadata["source_volume_uid"] = src.volumeUID
	m.Metadata["source_claim"] = src.claim
}
