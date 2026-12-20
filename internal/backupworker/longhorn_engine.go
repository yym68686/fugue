package backupworker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"fugue/internal/appmanageddb"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	runtimepkg "fugue/internal/runtime"
)

// LonghornClient supplies the Kubernetes object access needed to run backups.
type LonghornClient interface {
	GetJSON(ctx context.Context, path string, out any) error
	CreateJSON(ctx context.Context, path string, body, out any) error
	CloseIdleConnections()
}

type LonghornStore interface {
	ArtifactRecorder
	BackupBackendReader
}

type LonghornEngine struct {
	Store                 LonghornStore
	NewClient             func() (LonghornClient, error)
	ControlPlaneCluster   string
	ControlPlaneNamespace string
}

const (
	LonghornBackupEnabledEnv   = "FUGUE_BACKUP_LONGHORN_ENABLED"
	LonghornBackupNamespaceEnv = "FUGUE_BACKUP_LONGHORN_NAMESPACE"
	longhornBackupTargetEnv    = "FUGUE_BACKUP_LONGHORN_TARGET_NAME"
	longhornBackupPollEnv      = "FUGUE_BACKUP_LONGHORN_POLL_INTERVAL"
)

var errLonghornBackupUnavailable = errors.New("longhorn snapshot backup is unavailable")

type longhornBackupStatus struct {
	State            string `json:"state"`
	Error            string `json:"error"`
	URL              string `json:"url"`
	VolumeName       string `json:"volumeName"`
	VolumeSize       string `json:"volumeSize"`
	NewlyUploadBytes string `json:"newlyUploadDataSize"`
	SnapshotName     string `json:"snapshotName"`
	BackupTargetName string `json:"backupTargetName"`
}

// RunControlPlane reuses the same provider-neutral volume
// snapshot engine as app databases. The target is resolved from the
// configured control-plane CNPG cluster; no SQL connection or dump is used.
func (e LonghornEngine) RunControlPlane(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	clusterName := firstNonEmptyString(strings.TrimSpace(e.ControlPlaneCluster), "fugue-fugue-control-plane-postgres")
	service := clusterName
	synthetic := model.App{ID: "control-plane-postgres", Name: "fugue-control-plane", Spec: model.AppSpec{Postgres: &model.AppPostgresSpec{Database: "fugue", User: "fugue", Password: "control-plane-longhorn", RuntimeID: "control-plane", ServiceName: clusterName}}}
	run.AppID = synthetic.ID
	run.PolicyID = ""
	run.Target.AppID = synthetic.ID
	run.Target.Name = synthetic.Name
	run.Target.ServiceName = service
	run.Target.Database = "fugue"
	backend, err := e.Store.BackupBackendForClaim(ctx, run, "", true)
	if err != nil {
		return nil, err
	}
	artifacts, err := e.RunApp(ctx, run, synthetic, backend)
	for i := range artifacts {
		artifacts[i].Target.Type = model.BackupTargetControlPlaneDatabase
		artifacts[i].Manifest.Target.Type = model.BackupTargetControlPlaneDatabase
	}
	return artifacts, err
}

// RunApp asks Longhorn to snapshot the managed Postgres
// volume and upload the snapshot blocks to its configured R2 backup target.
// It deliberately does not read the live PVC and never falls back to pg_dump.
func (e LonghornEngine) RunApp(ctx context.Context, run model.BackupRun, app model.App, backend model.BackupBackend) ([]model.BackupArtifact, error) {
	return e.snapshot(ctx, run, app, backend, false)
}

func (e LonghornEngine) RunService(ctx context.Context, run model.BackupRun, app model.App) ([]model.BackupArtifact, error) {
	if run.Target.Type != model.BackupTargetPersistentStorage || run.Target.Engine != model.BackupEngineLonghornSnapshot ||
		run.Target.SourceID == "" || run.Target.SourceRevision == "" || run.AppID != app.ID || run.TenantID != app.TenantID || run.ProjectID != app.ProjectID || !run.Target.RemoteSnapshotRequired {
		return nil, sourceUnverified()
	}
	backend, err := e.Store.BackupBackendForClaim(ctx, run, app.TenantID, false)
	if err != nil {
		return nil, err
	}
	return e.snapshot(ctx, run, app, backend, true)
}

func (e LonghornEngine) snapshot(ctx context.Context, run model.BackupRun, app model.App, backend model.BackupBackend, service bool) ([]model.BackupArtifact, error) {
	if !LonghornBackupEnabled() {
		return nil, fmt.Errorf("%w: %s is not enabled", errLonghornBackupUnavailable, LonghornBackupEnabledEnv)
	}
	if model.NormalizeDataBackendProvider(backend.Provider) != model.DataBackendProviderCloudflareR2 {
		return nil, fmt.Errorf("%w: Longhorn backup requires a Cloudflare R2 backend", errLonghornBackupUnavailable)
	}
	client, err := e.NewClient()
	if err != nil {
		return nil, fmt.Errorf("%w: kubernetes client: %v", errLonghornBackupUnavailable, err)
	}
	defer client.CloseIdleConnections()
	var svc serviceSource
	var primary postgresSource
	var volumeName, serviceName, database, storageClass string
	controlPlane := !service && app.ID == "control-plane-postgres"
	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	if service {
		svc, err = serviceSourceFor(ctx, client, app, run.Target)
		if err != nil {
			return nil, err
		}
		volumeName, storageClass = svc.volume, app.Spec.PersistentStorage.StorageClassName
	} else {
		postgres := appmanageddb.OwnedPostgresSpec(app)
		if postgres == nil {
			return nil, fmt.Errorf("managed_postgres_missing: app has no Fugue-managed PostgreSQL database")
		}
		serviceName = firstNonEmptyString(postgres.ServiceName, run.Target.ServiceName)
		database = postgres.Database
		if controlPlane {
			namespace = firstNonEmptyString(strings.TrimSpace(e.ControlPlaneNamespace), "fugue-system")
			var pvc map[string]any
			pvc, volumeName, err = longhornPostgresVolume(ctx, client, namespace, serviceName)
			storageClass = longhornPVCStorageClass(pvc)
		} else {
			primary, err = postgresVolume(ctx, client, namespace, serviceName)
			volumeName, storageClass = primary.volume, primary.class
		}
		if err != nil {
			return nil, err
		}
	}
	longhornNS := firstNonEmptyString(strings.TrimSpace(getenv(LonghornBackupNamespaceEnv)), "longhorn-system")
	targetName := firstNonEmptyString(strings.TrimSpace(getenv(longhornBackupTargetEnv)), "default")
	volume, err := GetLonghornObject(ctx, client, longhornNS, "volumes", volumeName)
	if err != nil {
		return nil, fmt.Errorf("%w: read volume %s: %v", errLonghornBackupUnavailable, volumeName, err)
	}
	volumeSpec, _ := volume["spec"].(map[string]any)
	if strings.TrimSpace(longhornStringValue(volumeSpec["backupTargetName"])) != targetName {
		return nil, fmt.Errorf("%w: volume %s backupTargetName is not %q", errLonghornBackupUnavailable, volumeName, targetName)
	}
	backupTarget, err := GetLonghornObject(ctx, client, longhornNS, "backuptargets", targetName)
	if err != nil {
		return nil, fmt.Errorf("%w: read backup target %s: %v", errLonghornBackupUnavailable, targetName, err)
	}
	targetSpec, _ := backupTarget["spec"].(map[string]any)
	targetStatus, _ := backupTarget["status"].(map[string]any)
	if !boolValue(targetStatus["available"]) {
		return nil, fmt.Errorf("%w: backup target %s is not available", errLonghornBackupUnavailable, targetName)
	}
	backupTargetURL := longhornStringValue(targetSpec["backupTargetURL"])
	if !strings.HasPrefix(strings.ToLower(backupTargetURL), "s3://") {
		return nil, fmt.Errorf("%w: backup target %s is not an S3/R2 target", errLonghornBackupUnavailable, targetName)
	}

	if service && !matchesServiceRepository(backend, backupTargetURL) {
		return nil, RepositoryUnavailable()
	}
	if !controlPlane && !service && !MatchesBackupRepository(backend, backupTargetURL) {
		return nil, ErrBackendNotAuthorized
	}
	snapshotName, backupName, err := EnsureLonghornBackupSource(ctx, client, longhornNS, run.ID, volumeName)
	if err != nil {
		return nil, err
	}
	// Local snapshots are durable cleanup candidates, not process-local defers.
	// The serialized CI reconciler retires them only after ALL ledger aliases
	// are terminal/remote-deleted and native purge can satisfy its space gates.
	if backupName == "" {
		if err := waitForLonghornSnapshot(ctx, client, longhornNS, snapshotName); err != nil {
			return nil, err
		}
		if service {
			if _, err = serviceSourceFor(ctx, client, app, run.Target); err != nil {
				return nil, err
			}
		}
		if !service && !controlPlane {
			if err := primary.stable(ctx, client, namespace, serviceName); err != nil {
				return nil, err
			}
		}
		now := time.Now().UTC().Format(time.RFC3339Nano)
		backup := map[string]any{
			"apiVersion": "longhorn.io/v1beta2", "kind": "Backup",
			"metadata": map[string]any{"name": LonghornRunObjectName(run.ID), "namespace": longhornNS, "labels": map[string]string{"fugue.pro/backup-run": run.ID}},
			"spec":     map[string]any{"snapshotName": snapshotName, "backupMode": "incremental", "syncRequestedAt": now},
		}
		if service {
			backup["metadata"].(map[string]any)["annotations"] = svc.annotations()
		}
		var created map[string]any
		if err := longhornCreate(ctx, client, longhornNS, "backups", backup, &created); err != nil {
			return nil, fmt.Errorf("%w: create backup: %v", errLonghornBackupUnavailable, err)
		}
		backupName = LonghornObjectName(created)
		if backupName == "" {
			return nil, fmt.Errorf("%w: Longhorn backup response did not include metadata.name", errLonghornBackupUnavailable)
		}
	}
	status, err := waitForLonghornBackup(ctx, client, longhornNS, backupName, targetName)
	if err != nil {
		return nil, err
	}

	backendObject, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return nil, err
	}
	version := VersionLabel(run.Version)
	target := model.NormalizeBackupTarget(run.Target)
	if !controlPlane {
		target.TenantID, target.ProjectID, target.AppID = app.TenantID, app.ProjectID, app.ID
		if !service {
			target.Type = model.BackupTargetAppDatabase
		}
	}
	target.Name, target.ServiceName, target.Database = app.Name, serviceName, database
	baseKey := path.Join("apps", app.TenantID, app.ProjectID, app.ID, run.ID)
	artifactAppID := app.ID
	artifactTenantID := app.TenantID
	artifactProjectID := app.ProjectID
	if controlPlane {
		// The control-plane target is a platform resource, not a tenant app;
		// the synthetic resolver ID must never be written to the app FK.
		baseKey = path.Join("control-plane", run.ID)
		artifactAppID, artifactTenantID, artifactProjectID = "", "", ""
	}
	if service {
		baseKey = path.Join(baseKey, "persistent-storage")
	}
	manifestKey := baseKey + "/manifest.json"
	logicalBytes := LonghornSizeBytes(status.VolumeSize)
	sizeBytes := LonghornSizeBytes(status.NewlyUploadBytes)
	uploaded, parseErr := strconv.ParseInt(strings.TrimSpace(status.NewlyUploadBytes), 10, 64)
	if parseErr != nil || uploaded < 0 {
		sizeBytes = 0
		if !service {
			sizeBytes = logicalBytes
		}
	}
	if logicalBytes < 0 {
		logicalBytes = 0
	}
	manifest := model.NormalizeBackupManifest(model.BackupManifest{
		RunID: run.ID, PolicyID: run.PolicyID, Target: target,
		Kind: model.BackupArtifactKindLonghornSnapshot, Version: version, Format: "longhorn-remote-backup",
		ManifestObjectKey: manifestKey, SizeBytes: sizeBytes, LogicalBytes: logicalBytes,
		Metadata: map[string]string{
			"backup_engine": "longhorn-snapshot", "backup_source": "longhorn-volume", "volume_name": volumeName,
			"snapshot_name": snapshotName, "longhorn_backup_name": backupName, "longhorn_backup_url": status.URL,
			"longhorn_namespace": longhornNS,
			"backup_target_name": targetName, "storage_class": storageClass,
			"backup_target_url": backupTargetURL,
			"local_staging":     "false", "database_replica": "false", "pg_dump": "false", "wal_required": "true",
		}, CreatedAt: time.Now().UTC(),
	})
	if parseErr == nil && uploaded >= 0 {
		manifest.Metadata["uploaded_bytes"] = strconv.FormatInt(uploaded, 10)
	}
	if !service && !controlPlane {
		manifest.ArtifactID = "backup_artifact_" + identity(run.ID, primary.clusterUID, primary.claimUID, primary.pvUID)[:28]
		if err := primary.stable(ctx, client, namespace, serviceName); err != nil {
			return nil, err
		}
		manifest.Metadata["consistency"] = "crash_consistent"
		manifest.Metadata["source_scope"] = "managed_postgres"
		manifest.Metadata["cnpg_cluster_uid"] = primary.clusterUID
		manifest.Metadata["cnpg_primary"] = primary.instance
		manifest.Metadata["source_pvc_uid"] = primary.claimUID
		manifest.Metadata["source_pv_uid"] = primary.pvUID
	}
	if service {
		svc.bindManifest(&manifest)
	}
	if !controlPlane {
		if status.Error != "" || status.VolumeName != volumeName || status.BackupTargetName != targetName || status.SnapshotName != snapshotName || logicalBytes <= 0 {
			return nil, sourceUnverified()
		}
		if service {
			if _, err = serviceSourceFor(ctx, client, app, run.Target); err != nil {
				return nil, err
			}
		}
		if err = VerifyLonghornRemote(ctx, e.NewClient, longhornNS, run.ID, manifest); err != nil {
			return nil, err
		}
		manifest.Metadata["repository_verification"] = "config_verified"
		if err = VerifyRemoteConfig(ctx, backendObject, &manifest); err != nil {
			return nil, err
		}
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := backendObject.PutObject(ctx, manifestKey, strings.NewReader(string(manifestBytes)), int64(len(manifestBytes))); err != nil {
		return nil, fmt.Errorf("upload Longhorn backup manifest: %w", err)
	}
	if !controlPlane {
		sum := sha256.Sum256(manifestBytes)
		if err = backendObject.VerifySHA256(ctx, manifestKey, int64(len(manifestBytes)), fmt.Sprintf("%x", sum)); err != nil {
			return nil, err
		}
	}
	artifact, err := e.Store.CreateBackupArtifactForRun(model.BackupArtifact{
		ID:    manifest.ArtifactID,
		RunID: run.ID, PolicyID: run.PolicyID, TenantID: artifactTenantID, ProjectID: artifactProjectID, AppID: artifactAppID,
		Target: target, BackendID: backend.ID, Kind: model.BackupArtifactKindLonghornSnapshot, Version: version,
		ObjectKey: "", ManifestObjectKey: manifestKey, SizeBytes: sizeBytes, LogicalBytes: logicalBytes,
		Status: model.BackupArtifactStatusActive, Billable: backend.Billable, BillingClass: BillingClass(backend), Manifest: manifest,
	}, run.LeaseOwner)
	if err != nil {
		return nil, err
	}
	return []model.BackupArtifact{artifact}, nil
}

func LonghornBackupEnabled() bool {
	v := strings.ToLower(strings.TrimSpace(getenv(LonghornBackupEnabledEnv)))
	return v == "1" || v == "true" || v == "yes"
}

func getenv(key string) string { return strings.TrimSpace(os.Getenv(key)) }

func longhornStringValue(v any) string { s, _ := v.(string); return strings.TrimSpace(s) }

func LonghornObjectName(obj map[string]any) string {
	metadata, _ := obj["metadata"].(map[string]any)
	return longhornStringValue(metadata["name"])
}

func LonghornSizeBytes(raw string) int64 {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func longhornPostgresVolume(ctx context.Context, client LonghornClient, namespace, serviceName string) (map[string]any, string, error) {
	// A CNPG cluster can have several PVCs while a switchover or storage
	// migration is in progress. Backing up an arbitrary PVC could capture a
	// stale replica, so require the single PVC explicitly marked primary.
	query := url.Values{"labelSelector": []string{"cnpg.io/cluster=" + serviceName + ",cnpg.io/instanceRole=primary"}}
	var list map[string]any
	if err := client.GetJSON(ctx, "/api/v1/namespaces/"+url.PathEscape(namespace)+"/persistentvolumeclaims?"+query.Encode(), &list); err != nil {
		return nil, "", fmt.Errorf("list postgres PVCs: %w", err)
	}
	items, _ := list["items"].([]any)
	if len(items) == 0 {
		return nil, "", fmt.Errorf("%w: no primary CNPG PVC for cluster %s", errLonghornBackupUnavailable, serviceName)
	}
	if len(items) > 1 {
		return nil, "", fmt.Errorf("%w: found %d primary CNPG PVCs for cluster %s", errLonghornBackupUnavailable, len(items), serviceName)
	}
	for _, raw := range items {
		pvc, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		spec, _ := pvc["spec"].(map[string]any)
		pv := longhornStringValue(spec["volumeName"])
		if pv == "" {
			continue
		}
		var pvObj map[string]any
		if err := client.GetJSON(ctx, "/api/v1/persistentvolumes/"+url.PathEscape(pv), &pvObj); err != nil {
			return nil, "", fmt.Errorf("read postgres PV %s: %w", pv, err)
		}
		pvSpec, _ := pvObj["spec"].(map[string]any)
		csi, _ := pvSpec["csi"].(map[string]any)
		handle := longhornStringValue(csi["volumeHandle"])
		if longhornStringValue(csi["driver"]) != "driver.longhorn.io" || handle == "" {
			return nil, "", fmt.Errorf("%w: postgres PVC uses CSI driver %q", errLonghornBackupUnavailable, longhornStringValue(csi["driver"]))
		}
		return pvc, handle, nil
	}
	return nil, "", fmt.Errorf("%w: primary CNPG PVC for cluster %s is not Longhorn-backed", errLonghornBackupUnavailable, serviceName)
}

func longhornPVCStorageClass(pvc map[string]any) string {
	spec, _ := pvc["spec"].(map[string]any)
	return longhornStringValue(spec["storageClassName"])
}

func GetLonghornObject(ctx context.Context, client LonghornClient, namespace, resource, name string) (map[string]any, error) {
	var out map[string]any
	err := client.GetJSON(ctx, "/apis/longhorn.io/v1beta2/namespaces/"+url.PathEscape(namespace)+"/"+resource+"/"+url.PathEscape(name), &out)
	return out, err
}

func findLonghornBackup(ctx context.Context, client LonghornClient, namespace, runID string) (map[string]any, error) {
	return findLonghornRunResource(ctx, client, namespace, "backups", runID)
}

func findLonghornRunResource(ctx context.Context, client LonghornClient, namespace, resource, runID string) (map[string]any, error) {
	query := url.Values{"labelSelector": []string{"fugue.pro/backup-run=" + runID}}
	var list map[string]any
	if err := client.GetJSON(ctx, "/apis/longhorn.io/v1beta2/namespaces/"+url.PathEscape(namespace)+"/"+resource+"?"+query.Encode(), &list); err != nil {
		return nil, err
	}
	meta, _ := list["metadata"].(map[string]any)
	if longhornStringValue(meta["continue"]) != "" {
		return nil, errors.New("Longhorn run inventory is truncated")
	}
	items, ok := list["items"].([]any)
	if !ok {
		return nil, errors.New("Longhorn run inventory is missing items")
	}
	if len(items) == 0 {
		return nil, nil
	}
	var found map[string]any
	for _, raw := range items {
		item, ok := raw.(map[string]any)
		if !ok {
			return nil, errors.New("Longhorn run inventory contains an invalid item")
		}
		if found != nil {
			return nil, fmt.Errorf("multiple Longhorn %s found for run %s", resource, runID)
		}
		found = item
	}
	return found, nil
}

func longhornCreate(ctx context.Context, client LonghornClient, namespace, resource string, body map[string]any, out *map[string]any) error {
	return client.CreateJSON(ctx, "/apis/longhorn.io/v1beta2/namespaces/"+url.PathEscape(namespace)+"/"+resource, body, out)
}

func waitForLonghornSnapshot(ctx context.Context, client LonghornClient, namespace, name string) error {
	return pollLonghorn(ctx, func() (bool, error) {
		obj, err := GetLonghornObject(ctx, client, namespace, "snapshots", name)
		if err != nil {
			return false, err
		}
		status, _ := obj["status"].(map[string]any)
		if e := longhornStringValue(status["error"]); e != "" {
			return false, fmt.Errorf("Longhorn snapshot failed: %s", e)
		}
		return boolValue(status["readyToUse"]), nil
	})
}

func waitForLonghornBackup(ctx context.Context, client LonghornClient, namespace, name, target string) (longhornBackupStatus, error) {
	var latest longhornBackupStatus
	err := pollLonghorn(ctx, func() (bool, error) {
		obj, err := GetLonghornObject(ctx, client, namespace, "backups", name)
		if err != nil {
			return false, err
		}
		statusRaw, _ := obj["status"].(map[string]any)
		b, _ := json.Marshal(statusRaw)
		latest = longhornBackupStatus{}
		if err := json.Unmarshal(b, &latest); err != nil {
			return false, fmt.Errorf("invalid Longhorn backup status: %w", err)
		}
		if latest.BackupTargetName != "" && latest.BackupTargetName != target {
			return false, fmt.Errorf("Longhorn backup target mismatch: got %q want %q", latest.BackupTargetName, target)
		}
		switch strings.ToLower(latest.State) {
		case "completed":
			return true, nil
		case "error":
			return false, fmt.Errorf("Longhorn backup failed: %s", latest.Error)
		}
		return false, nil
	})
	if err != nil {
		return latest, err
	}
	return latest, nil
}

func pollLonghorn(ctx context.Context, check func() (bool, error)) error {
	interval := 5 * time.Second
	if d, err := time.ParseDuration(strings.TrimSpace(getenv(longhornBackupPollEnv))); err == nil && d > 0 && d < time.Minute {
		interval = d
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		ok, err := check()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func boolValue(v any) bool { b, _ := v.(bool); return b }

// A deterministic name closes the accepted-POST/lost-response restart window.
// Labels still discover old generateName objects; an ambiguous inventory must
// never be interpreted as permission to create another snapshot or backup.
func LonghornRunObjectName(runID string) string {
	return fmt.Sprintf("fugue-backup-%x", sha256.Sum256([]byte(runID)))[:53]
}

func ValidateLonghornRunObject(obj map[string]any, runID string) error {
	meta, _ := obj["metadata"].(map[string]any)
	labels, _ := meta["labels"].(map[string]any)
	if LonghornObjectName(obj) == "" || longhornStringValue(meta["uid"]) == "" || meta["deletionTimestamp"] != nil || longhornStringValue(labels["fugue.pro/backup-run"]) != runID {
		return fmt.Errorf("Longhorn run object identity or ownership changed")
	}
	return nil
}

func EnsureLonghornBackupSource(ctx context.Context, client LonghornClient, namespace, runID, volume string) (string, string, error) {
	backup, err := findLonghornBackup(ctx, client, namespace, runID)
	if err != nil {
		return "", "", fmt.Errorf("find existing Longhorn backup: %w", err)
	}
	if backup != nil {
		if err := ValidateLonghornRunObject(backup, runID); err != nil {
			return "", "", err
		}
		status, _ := backup["status"].(map[string]any)
		spec, _ := backup["spec"].(map[string]any)
		snapshot := firstNonEmptyString(longhornStringValue(status["snapshotName"]), longhornStringValue(spec["snapshotName"]))
		if snapshot == "" || (longhornStringValue(status["volumeName"]) != "" && longhornStringValue(status["volumeName"]) != volume) ||
			(longhornStringValue(spec["snapshotName"]) != "" && longhornStringValue(spec["snapshotName"]) != snapshot) {
			return "", "", fmt.Errorf("existing Longhorn backup source differs")
		}
		if longhornStringValue(status["state"]) == "Completed" && longhornStringValue(status["volumeName"]) != volume {
			return "", "", fmt.Errorf("completed Longhorn backup volume is unverified")
		}
		if state := longhornStringValue(status["state"]); state != "Completed" && state != "Error" {
			// A pending Backup may not have populated status.volumeName yet.
			// Bind its source to this exact run/volume instead of trusting the
			// label alone. Only Completed remote copies tolerate a gone source.
			source, err := GetLonghornObject(ctx, client, namespace, "snapshots", snapshot)
			if err != nil {
				return "", "", fmt.Errorf("verify pending Longhorn backup source: %w", err)
			}
			if err := ValidateLonghornRunObject(source, runID); err != nil {
				return "", "", err
			}
			sourceSpec, _ := source["spec"].(map[string]any)
			sourceStatus, _ := source["status"].(map[string]any)
			if LonghornObjectName(source) != snapshot || longhornStringValue(sourceSpec["volume"]) != volume || boolValue(sourceStatus["markRemoved"]) {
				return "", "", fmt.Errorf("pending Longhorn backup source changed")
			}
		}
		// A Completed remote backup remains reusable even if its old local
		// snapshot has already disappeared. Error copies also go straight to
		// the status poller so the original engine error/retry class survives.
		return snapshot, LonghornObjectName(backup), nil
	}
	snapshot, err := findLonghornRunResource(ctx, client, namespace, "snapshots", runID)
	if err != nil {
		return "", "", err
	}
	if snapshot == nil {
		body := map[string]any{
			"apiVersion": "longhorn.io/v1beta2", "kind": "Snapshot",
			"metadata": map[string]any{"name": LonghornRunObjectName(runID), "namespace": namespace, "labels": map[string]string{"fugue.pro/backup-run": runID}},
			"spec":     map[string]any{"volume": volume, "createSnapshot": true},
		}
		if err := longhornCreate(ctx, client, namespace, "snapshots", body, &snapshot); err != nil {
			// A subsequent worker re-reads the inventory. Never blindly replay
			// an ambiguous create or replace an object on a name conflict.
			return "", "", fmt.Errorf("create Longhorn snapshot: %w", err)
		}
	}
	if err := ValidateLonghornRunObject(snapshot, runID); err != nil {
		return "", "", err
	}
	spec, _ := snapshot["spec"].(map[string]any)
	status, _ := snapshot["status"].(map[string]any)
	if longhornStringValue(spec["volume"]) != volume || boolValue(status["markRemoved"]) {
		return "", "", fmt.Errorf("existing Longhorn snapshot volume or removal state differs")
	}
	return LonghornObjectName(snapshot), "", nil
}

// Longhorn writes through the cluster's target. A tenant backend with a
// matching bucket name does not establish ownership of that repository.
func matchesServiceRepository(b model.BackupBackend, target string) bool {
	return b.ID != "" && b.TenantID == "" && b.FugueManaged && MatchesBackupRepository(b, target)
}

func MatchesBackupRepository(b model.BackupBackend, target string) bool {
	a := model.BackupArtifact{Kind: model.BackupArtifactKindLonghornSnapshot, Manifest: model.BackupManifest{Metadata: map[string]string{"backup_target_url": target}}}
	return model.NormalizeDataBackendProvider(b.Provider) == model.DataBackendProviderCloudflareR2 &&
		inventoryscan.RepositoryPrefix(a, model.BackupBackendAsDataBackend(b)) != ""
}
