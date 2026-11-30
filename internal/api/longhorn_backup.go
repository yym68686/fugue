package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/model"
)

const (
	longhornBackupEngineEnabledEnv = backupworker.LonghornBackupEnabledEnv
	longhornBackupNamespaceEnv     = backupworker.LonghornBackupNamespaceEnv
)

type backupLonghornClient struct{ *kubeLogsClient }

func (c backupLonghornClient) GetJSON(ctx context.Context, resourcePath string, out any) error {
	return c.doJSON(ctx, http.MethodGet, resourcePath, out)
}

func (c backupLonghornClient) CreateJSON(ctx context.Context, resourcePath string, body, out any) error {
	return c.doJSONBody(ctx, http.MethodPost, resourcePath, body, out)
}

func (c backupLonghornClient) CloseIdleConnections() { c.closeIdleConnections() }

func (s *Server) backupLonghornEngine() backupworker.LonghornEngine {
	factory := s.newBackupLonghornClient
	if factory == nil {
		factory = newKubeLogsClient
	}
	return backupworker.LonghornEngine{
		Store: s.store,
		NewClient: func() (backupworker.LonghornClient, error) {
			client, err := factory("")
			if err != nil {
				return nil, err
			}
			return backupLonghornClient{client}, nil
		},
		ControlPlaneCluster:   s.controlPlanePostgresClusterName,
		ControlPlaneNamespace: s.controlPlaneNamespace,
	}
}

func (s *Server) runControlPlaneLonghornBackup(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	return s.backupLonghornEngine().RunControlPlane(ctx, run)
}

func (s *Server) runAppDatabaseLonghornBackup(ctx context.Context, run model.BackupRun, app model.App, backend model.BackupBackend) ([]model.BackupArtifact, error) {
	return s.backupLonghornEngine().RunApp(ctx, run, app, backend)
}

func longhornBackupEnabled() bool { return backupworker.LonghornBackupEnabled() }

func getenv(key string) string { return strings.TrimSpace(os.Getenv(key)) }

func longhornStringValue(v any) string { s, _ := v.(string); return strings.TrimSpace(s) }

func longhornObjectName(obj map[string]any) string { return backupworker.LonghornObjectName(obj) }

func longhornGet(ctx context.Context, client *kubeLogsClient, namespace, resource, name string) (map[string]any, error) {
	return backupworker.GetLonghornObject(ctx, backupLonghornClient{client}, namespace, resource, name)
}

// deleteLonghornErrorBackup re-reads the object immediately before deletion
// and sends Kubernetes UID/resourceVersion preconditions.  This prevents a
// stale inventory item from deleting a replacement Backup CR with the same
// name after a controller restart.
func deleteLonghornErrorBackup(ctx context.Context, client *kubeLogsClient, namespace, name string, observed map[string]any, runID string, now time.Time, grace time.Duration) error {
	if !longhornResourceName.MatchString(namespace) || !longhornResourceName.MatchString(name) {
		return errors.New("invalid Longhorn Error backup identity")
	}
	path := "/apis/longhorn.io/v1beta2/namespaces/" + url.PathEscape(namespace) + "/backups/" + url.PathEscape(name)
	current, err := longhornGet(ctx, client, namespace, "backups", name)
	if isKubeNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !longhornErrorBackupEligible(current, now, grace) {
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
	if !longhornResourceName.MatchString(snapshotName) {
		return errors.New("Longhorn Error backup lacks snapshot identity")
	}
	source, err := longhornGet(ctx, client, namespace, "snapshots", snapshotName)
	if err != nil && !isKubeNotFound(err) {
		return fmt.Errorf("Longhorn Error backup source observation failed: %w", err)
	}
	if err == nil {
		// Zero-upload lock errors may be retired while their exact owned
		// local source remains intact. Requiring the source to disappear
		// first deadlocks with the durable GC's no-remote-reference gate.
		// This deletes ONLY failed remote metadata, never the Snapshot.
		if err := backupworker.ValidateLonghornRunObject(source, runID); err != nil || backupworker.LonghornObjectName(source) != snapshotName {
			return errors.New("Longhorn Error backup source ownership is unconfirmed")
		}
		sourceSpec, _ := source["spec"].(map[string]any)
		if !longhornResourceName.MatchString(longhornStringValue(sourceSpec["volume"])) {
			return errors.New("Longhorn Error backup source volume is unconfirmed")
		}
	}
	return client.doJSONBody(ctx, http.MethodDelete, path, map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": uid, "resourceVersion": revision},
	}, nil)
}

func boolValue(v any) bool { b, _ := v.(bool); return b }
