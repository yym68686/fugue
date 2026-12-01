package backupworker

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

const (
	backupLonghornErrorGCGrace   = 24 * time.Hour
	backupLonghornErrorGCLimit   = 50
	backupLonghornErrorGCTimeout = 45 * time.Second
)

type LonghornCleanupClient interface {
	LonghornClient
	DeleteJSON(context.Context, string, any) error
	IsNotFound(error) bool
}

// Only failed metadata is collected here. Longhorn's finalizer retains control
// of deletion; Fugue never removes finalizers or repository shared blocks.
func (c Cleanup) SweepLonghornErrors(parent context.Context) {
	if !LonghornBackupEnabled() {
		return
	}
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, backupLonghornErrorGCTimeout)
	defer cancel()
	_, err := c.WithLock(ctx, storecontract.BackupLonghornErrorGCLock, func(ctx context.Context) error {
		client, err := c.NewLonghornClient()
		if err != nil {
			return err
		}
		defer client.CloseIdleConnections()
		return c.ReconcileLonghornErrors(ctx, client, time.Now().UTC())
	})
	if err != nil && c.Log != nil && !errors.Is(err, context.Canceled) {
		c.Log.Printf("Longhorn Error backup GC sweep failed: %v", err)
	}
}

func (c Cleanup) ReconcileLonghornErrors(ctx context.Context, client LonghornCleanupClient, now time.Time) error {
	namespace := firstNonEmptyString(os.Getenv(LonghornBackupNamespaceEnv), "longhorn-system")
	if !LonghornResourceName.MatchString(namespace) {
		return fmt.Errorf("invalid Longhorn namespace %q", namespace)
	}
	query := url.Values{"limit": {"500"}, "labelSelector": {"fugue.pro/backup-run"}}
	requested := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var list struct {
			Items    []map[string]any `json:"items"`
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
		}
		apiPath := "/apis/longhorn.io/v1beta2/namespaces/" + url.PathEscape(namespace) + "/backups?" + query.Encode()
		if err := client.GetJSON(ctx, apiPath, &list); err != nil {
			return err
		}
		for _, backup := range list.Items {
			if !LonghornErrorBackupEligible(backup, now, backupLonghornErrorGCGrace) {
				continue
			}
			metadata, _ := backup["metadata"].(map[string]any)
			labels, _ := metadata["labels"].(map[string]any)
			runID := longhornStringValue(labels["fugue.pro/backup-run"])
			run, err := c.Store.GetBackupRun(runID, "", true)
			if err != nil || run.Status != model.BackupRunStatusFailed || !RunHasLonghornLockConflict(run) ||
				run.FinishedAt == nil || run.FinishedAt.After(now.Add(-backupLonghornErrorGCGrace)) {
				continue
			}
			if exists, err := c.Store.BackupArtifactExistsForRun(runID); err != nil || exists {
				continue
			}
			if c.longhornErrorBackupHasActiveNewerRun(run) {
				continue
			}
			name := LonghornObjectName(backup)
			if err := DeleteLonghornErrorBackup(ctx, client, namespace, name, backup, runID, now, backupLonghornErrorGCGrace); err != nil {
				if c.Log != nil {
					c.Log.Printf("Longhorn Error backup GC deferred run=%s backup=%s: %v", runID, name, err)
				}
				continue
			}
			if c.Log != nil {
				c.Log.Printf("Longhorn Error backup GC deletion requested run=%s backup=%s uid=%s", runID, name, longhornStringValue(metadata["uid"]))
			}
			requested++
			if requested >= backupLonghornErrorGCLimit {
				return nil
			}
		}
		if list.Metadata.Continue == "" {
			return nil
		}
		if list.Metadata.Continue == query.Get("continue") {
			return errors.New("Longhorn Error backup GC inventory repeated continuation token")
		}
		query.Set("continue", list.Metadata.Continue)
	}
}

func (c Cleanup) longhornErrorBackupHasActiveNewerRun(run model.BackupRun) bool {
	if run.PolicyID == "" {
		return false
	}
	policy, err := c.Store.GetBackupPolicy(run.PolicyID, "", true)
	if err != nil {
		return true
	}
	if policy.LastRunID == "" || policy.LastRunID == run.ID {
		return false
	}
	newer, err := c.Store.GetBackupRun(policy.LastRunID, "", true)
	if err != nil {
		return true
	}
	return newer.Status == model.BackupRunStatusPending || newer.Status == model.BackupRunStatusRunning
}

func LonghornErrorBackupEligible(backup map[string]any, now time.Time, grace time.Duration) bool {
	metadata, _ := backup["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	if longhornStringValue(labels["fugue.pro/backup-run"]) == "" || longhornStringValue(metadata["deletionTimestamp"]) != "" {
		return false
	}
	status, _ := backup["status"].(map[string]any)
	if !strings.EqualFold(longhornStringValue(status["state"]), "Error") || !IsLonghornLockConflict(longhornStringValue(status["error"])) {
		return false
	}
	for _, key := range []string{"url", "volumeName", "backupCreatedAt", "size", "newlyUploadDataSize", "reUploadedDataSize"} {
		if value, exists := status[key]; exists && value != "" && value != "0" && value != float64(0) && value != int(0) {
			return false
		}
	}
	if value, exists := status["progress"]; exists && value != float64(0) && value != int(0) {
		return false
	}
	createdAt, err := time.Parse(time.RFC3339Nano, longhornStringValue(metadata["creationTimestamp"]))
	return err == nil && !createdAt.IsZero() && !createdAt.After(now.Add(-grace))
}

var ErrLonghornCleanupPending = errors.New("Longhorn remote backup deletion is pending; awaiting engine finalizer")
var LonghornResourceName = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)

// One bounded, restart-safe reconciliation step. Never deletes repository blocks.
// Longhorn's finalizer owns remote deletion, restore interlocks and shared-block GC.
func CleanupLonghornBackup(ctx context.Context, client LonghornCleanupClient, artifact model.BackupArtifact, backend model.DataBackend) error {
	if artifact.Kind != model.BackupArtifactKindLonghornSnapshot || artifact.Protected ||
		(artifact.Status != model.BackupArtifactStatusDeleted && artifact.Status != model.BackupArtifactStatusExpired) {
		return errors.New("Longhorn cleanup requires an unprotected terminal artifact")
	}
	m := artifact.Manifest.Metadata
	namespace := firstNonEmptyString(m["longhorn_namespace"], os.Getenv(LonghornBackupNamespaceEnv), "longhorn-system")
	name, volume, target := m["longhorn_backup_name"], m["volume_name"], m["backup_target_name"]
	for _, value := range []string{namespace, name, volume, target} {
		if len(value) > 253 || !LonghornResourceName.MatchString(value) {
			return errors.New("invalid Longhorn cleanup identity")
		}
	}
	if artifact.RunID == "" || inventoryscan.RepositoryPrefix(artifact, backend) == "" {
		return errors.New("Longhorn repository does not belong to backup backend")
	}
	u, err := url.Parse(m["longhorn_backup_url"])
	if err != nil || u.User == nil {
		return errors.New("invalid Longhorn backup URL")
	}
	query := u.Query()
	if len(query) != 2 || len(query["backup"]) != 1 || len(query["volume"]) != 1 || query.Get("backup") != name || query.Get("volume") != volume {
		return errors.New("Longhorn backup URL identity mismatch")
	}
	u.RawQuery = ""
	if u.String() != m["backup_target_url"] {
		return errors.New("Longhorn backup URL repository mismatch")
	}
	liveTarget, err := GetLonghornObject(ctx, client, namespace, "backuptargets", target)
	if err != nil {
		return fmt.Errorf("verify Longhorn backup target: %w", err)
	}
	spec, _ := liveTarget["spec"].(map[string]any)
	if longhornStringValue(spec["backupTargetURL"]) != m["backup_target_url"] {
		return errors.New("Longhorn live backup target changed")
	}
	obj, err := GetLonghornObject(ctx, client, namespace, "backups", name)
	if client.IsNotFound(err) {
		return nil
	} // Finalizer completion is the engine's deletion receipt.
	if err != nil {
		return fmt.Errorf("inspect Longhorn backup: %w", err)
	}
	metadata, _ := obj["metadata"].(map[string]any)
	labels, _ := metadata["labels"].(map[string]any)
	status, _ := obj["status"].(map[string]any)
	if longhornStringValue(labels["fugue.pro/backup-run"]) != artifact.RunID ||
		longhornStringValue(status["volumeName"]) != volume || longhornStringValue(status["backupTargetName"]) != target ||
		longhornStringValue(status["url"]) != m["longhorn_backup_url"] {
		return errors.New("Longhorn live backup ownership mismatch")
	}
	if longhornStringValue(metadata["deletionTimestamp"]) != "" {
		return ErrLonghornCleanupPending
	}
	finalizers, _ := metadata["finalizers"].([]any)
	engineFinalizer := false
	for _, f := range finalizers {
		if f == "longhorn.io" {
			engineFinalizer = true
		}
	}
	uid, revision := longhornStringValue(metadata["uid"]), longhornStringValue(metadata["resourceVersion"])
	if !engineFinalizer || uid == "" || revision == "" {
		return errors.New("Longhorn backup lacks finalizer or deletion preconditions")
	}
	if !strings.EqualFold(longhornStringValue(status["state"]), "Completed") {
		return errors.New("Longhorn backup is not completed; cleanup deferred")
	}
	// One deletion per repository volume. A second finalizer would otherwise
	// start another expensive GC which only contends for the same engine lock.
	query = url.Values{"limit": {"500"}}
	seen := map[string]bool{}
	for {
		var list struct {
			Items []struct {
				Metadata struct {
					Name              string
					DeletionTimestamp *string
				}
				Status struct{ VolumeName, BackupTargetName string }
			}
			Metadata struct{ Continue string }
		}
		if err := client.GetJSON(ctx, "/apis/longhorn.io/v1beta2/namespaces/"+url.PathEscape(namespace)+"/backups?"+query.Encode(), &list); err != nil {
			return fmt.Errorf("inspect volume cleanup queue: %w", err)
		}
		for _, other := range list.Items {
			if other.Metadata.Name != name && other.Metadata.DeletionTimestamp != nil && other.Status.VolumeName == volume && other.Status.BackupTargetName == target {
				return ErrLonghornCleanupPending
			}
		}
		if list.Metadata.Continue == "" {
			break
		}
		if seen[list.Metadata.Continue] {
			return errors.New("cleanup queue inventory repeated continuation token")
		}
		seen[list.Metadata.Continue] = true
		query.Set("continue", list.Metadata.Continue)
	}
	apiPath := "/apis/longhorn.io/v1beta2/namespaces/" + url.PathEscape(namespace) + "/backups/" + url.PathEscape(name)
	err = client.DeleteJSON(ctx, apiPath, map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": uid, "resourceVersion": revision},
	})
	if err != nil && !client.IsNotFound(err) {
		return fmt.Errorf("request Longhorn backup deletion: %w", err)
	}
	return ErrLonghornCleanupPending
}

// DeleteLonghornErrorBackup re-reads the object immediately before deletion
// and sends Kubernetes UID/resourceVersion preconditions.  This prevents a
// stale inventory item from deleting a replacement Backup CR with the same
// name after a controller restart.
func DeleteLonghornErrorBackup(ctx context.Context, client LonghornCleanupClient, namespace, name string, observed map[string]any, runID string, now time.Time, grace time.Duration) error {
	if !LonghornResourceName.MatchString(namespace) || !LonghornResourceName.MatchString(name) {
		return errors.New("invalid Longhorn Error backup identity")
	}
	path := "/apis/longhorn.io/v1beta2/namespaces/" + url.PathEscape(namespace) + "/backups/" + url.PathEscape(name)
	current, err := GetLonghornObject(ctx, client, namespace, "backups", name)
	if client.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !LonghornErrorBackupEligible(current, now, grace) {
		return errors.New("Longhorn Error backup changed or is no longer eligible")
	}
	observedMeta, _ := observed["metadata"].(map[string]any)
	currentMeta, _ := current["metadata"].(map[string]any)
	if longhornStringValue(observedMeta["uid"]) == "" || longhornStringValue(observedMeta["uid"]) != longhornStringValue(currentMeta["uid"]) {
		return errors.New("Longhorn Error backup UID changed")
	}
	labels, _ := currentMeta["labels"].(map[string]any)
	if longhornStringValue(labels["fugue.pro/backup-run"]) != runID {
		return errors.New("Longhorn Error backup ownership changed")
	}
	uid, revision := longhornStringValue(currentMeta["uid"]), longhornStringValue(currentMeta["resourceVersion"])
	if uid == "" || revision == "" {
		return errors.New("Longhorn Error backup lacks deletion preconditions")
	}
	finalizers, _ := currentMeta["finalizers"].([]any)
	engineOwned := false
	for _, finalizer := range finalizers {
		engineOwned = engineOwned || finalizer == "longhorn.io"
	}
	if !engineOwned {
		return errors.New("Longhorn Error backup lacks engine finalizer")
	}
	spec, _ := current["spec"].(map[string]any)
	snapshotName := longhornStringValue(spec["snapshotName"])
	if !LonghornResourceName.MatchString(snapshotName) {
		return errors.New("Longhorn Error backup lacks snapshot identity")
	}
	source, err := GetLonghornObject(ctx, client, namespace, "snapshots", snapshotName)
	if err != nil && !client.IsNotFound(err) {
		return fmt.Errorf("Longhorn Error backup source observation failed: %w", err)
	}
	if err == nil {
		// Zero-upload lock errors may be retired while their exact owned
		// local source remains intact. Requiring the source to disappear
		// first deadlocks with the durable GC's no-remote-reference gate.
		// This deletes ONLY failed remote metadata, never the Snapshot.
		if err := ValidateLonghornRunObject(source, runID); err != nil || LonghornObjectName(source) != snapshotName {
			return errors.New("Longhorn Error backup source ownership is unconfirmed")
		}
		sourceSpec, _ := source["spec"].(map[string]any)
		if !LonghornResourceName.MatchString(longhornStringValue(sourceSpec["volume"])) {
			return errors.New("Longhorn Error backup source volume is unconfirmed")
		}
	}
	return client.DeleteJSON(ctx, path, map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": uid, "resourceVersion": revision},
	})
}
