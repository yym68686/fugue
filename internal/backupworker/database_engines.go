package backupworker

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"path"
	"strings"
	"time"

	"fugue/internal/appmanageddb"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	runtimepkg "fugue/internal/runtime"
)

// DatabaseEngineStore supplies only the records needed to produce a database backup.
type DatabaseEngineStore interface {
	ArtifactLookup
	ArtifactRecorder
	BackupBackendReader
	GetApp(string) (model.App, error)
	GetBackupPolicy(string, string, bool) (model.BackupPolicy, error)
}

type DatabaseEngines struct {
	Store                DatabaseEngineStore
	Log                  *log.Logger
	ControlPlaneSource   func() string
	DescribeControlPlane func(*model.BackupManifest)
	AppPostgresPassword  func(context.Context, model.BackupRun) (string, error)
	AppSnapshot          func(context.Context, model.BackupRun, model.App, model.BackupBackend) ([]model.BackupArtifact, error)
}

func (e DatabaseEngines) RunControlPlane(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	if strings.TrimSpace(run.BackendID) == "" {
		return nil, fmt.Errorf("backup_backend_missing: backup backend is not configured")
	}
	backend, err := e.Store.BackupBackendForClaim(ctx, run, "", true)
	if err != nil {
		return nil, err
	}
	objectBackend, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return nil, err
	}
	var databaseURL string
	if e.ControlPlaneSource != nil {
		databaseURL = e.ControlPlaneSource()
	}
	if databaseURL == "" {
		return nil, fmt.Errorf("database_url_missing: control-plane database URL is not configured")
	}
	baseKey := path.Join("control-plane", time.Now().UTC().Format("2006/01/02/15"), run.ID)
	dump := PostgresDump{
		SourceURL: databaseURL, Label: "control-plane", Backend: backend,
		Manifest: model.BackupManifest{
			Kind:      model.BackupArtifactKindControlPlanePGDump,
			ObjectKey: baseKey + "/control-plane.dump", ManifestObjectKey: baseKey + "/manifest.json",
		},
		Describe: e.DescribeControlPlane,
	}
	return dump.Run(ctx, run, NewUpload(run, objectBackend, e.Store, e.Log), e.Store)
}

func (e DatabaseEngines) RunApp(ctx context.Context, run model.BackupRun) ([]model.BackupArtifact, error) {
	if strings.TrimSpace(run.BackendID) == "" {
		return nil, fmt.Errorf("backup_backend_missing: backup backend is not configured")
	}
	if strings.TrimSpace(run.AppID) == "" && strings.TrimSpace(run.Target.AppID) == "" {
		return nil, fmt.Errorf("app_id_missing: app database backup requires an app id")
	}
	appID := firstNonEmptyString(run.AppID, run.Target.AppID)
	app, err := e.Store.GetApp(appID)
	if err != nil {
		return nil, err
	}
	if ManagedPostgresTargetSuspended(app, run.Target) {
		return nil, ErrManagedPostgresSuspended
	}
	postgres := appmanageddb.OwnedPostgresSpec(app)
	if postgres == nil {
		return nil, fmt.Errorf("managed_postgres_missing: app has no Fugue-managed PostgreSQL database")
	}
	serviceName := firstNonEmptyString(postgres.ServiceName, run.Target.ServiceName)
	database := firstNonEmptyString(postgres.Database, run.Target.Database)
	user := strings.TrimSpace(postgres.User)
	password := strings.TrimSpace(postgres.Password)
	runtimeID := firstNonEmptyString(postgres.RuntimeID, app.Spec.RuntimeID, run.Target.RuntimeID)
	if serviceName == "" || database == "" {
		return nil, fmt.Errorf("managed_postgres_incomplete: service, database, user, and password are required")
	}
	namespace := runtimepkg.NamespaceForTenant(app.TenantID)
	host := model.PostgresRWServiceName(serviceName)
	if host == "" {
		return nil, fmt.Errorf("managed_postgres_incomplete: service name is required")
	}
	backendTenantID := app.TenantID
	platformBackup := app.ID == "control-plane-postgres"
	if platformBackup {
		backendTenantID = ""
	}
	backend, err := e.Store.BackupBackendForClaim(ctx, run, backendTenantID, platformBackup)
	if err != nil {
		return nil, err
	}
	policyEngine := strings.TrimSpace(run.Target.Engine)
	remoteSnapshotRequired := run.Target.RemoteSnapshotRequired
	if run.PolicyID != "" {
		policy, policyErr := e.Store.GetBackupPolicy(run.PolicyID, app.TenantID, false)
		if policyErr != nil {
			return nil, fmt.Errorf("backup_policy_unavailable: %w", policyErr)
		}
		policy = model.NormalizeBackupPolicy(policy)
		if policyEngine != "" && policy.Engine != policyEngine || remoteSnapshotRequired && !policy.RemoteSnapshotRequired {
			return nil, SourceChanged()
		}
		policyEngine = policy.Engine
		remoteSnapshotRequired = policy.RemoteSnapshotRequired
	}
	resolvedTarget, resolvedEngine, err := ResolveEngine(run.Target, policyEngine, remoteSnapshotRequired)
	if err != nil {
		return nil, err
	}
	run.Target = resolvedTarget
	if resolvedEngine == model.BackupEngineLonghornSnapshot {
		if e.AppSnapshot == nil {
			return nil, fmt.Errorf("backup_engine_unavailable: %s", resolvedEngine)
		}
		return e.AppSnapshot(ctx, run, app, backend)
	}
	if user == "" || password == "" && e.AppPostgresPassword == nil {
		return nil, fmt.Errorf("managed_postgres_incomplete: service, database, user, and password are required")
	}
	if e.AppPostgresPassword != nil {
		password, err = e.AppPostgresPassword(ctx, run)
		if err != nil {
			return nil, fmt.Errorf("managed_postgres_credential_unavailable: %w", err)
		}
		password = strings.TrimSpace(password)
		if password == "" {
			return nil, fmt.Errorf("managed_postgres_incomplete: service, database, user, and password are required")
		}
	}
	databaseURL := (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   host + "." + namespace + ".svc.cluster.local:5432",
		Path:   "/" + database,
		RawQuery: url.Values{
			"sslmode": []string{"disable"},
		}.Encode(),
	}).String()
	objectBackend, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return nil, err
	}
	target := model.NormalizeBackupTarget(run.Target)
	target.Type = model.BackupTargetAppDatabase
	target.TenantID = app.TenantID
	target.ProjectID = app.ProjectID
	target.AppID = app.ID
	target.Name = firstNonEmptyString(target.Name, app.Name)
	target.Database = database
	target.RuntimeID = runtimeID
	target.ServiceName = serviceName
	baseKey := path.Join("apps", app.TenantID, app.ProjectID, app.ID, run.ID)
	run.TenantID, run.ProjectID, run.AppID, run.Target = app.TenantID, app.ProjectID, app.ID, target
	dump := PostgresDump{
		SourceURL: databaseURL, Label: "app database", Backend: backend,
		Manifest: model.BackupManifest{
			Kind:      model.BackupArtifactKindAppPGDump,
			ObjectKey: baseKey + "/database.dump", ManifestObjectKey: baseKey + "/manifest.json",
			Metadata: map[string]string{
				"app_id":        app.ID,
				"app_name":      app.Name,
				"tenant_id":     app.TenantID,
				"project_id":    app.ProjectID,
				"runtime_id":    runtimeID,
				"namespace":     namespace,
				"service_name":  serviceName,
				"database":      database,
				"cnpg_cluster":  serviceName,
				"restore_modes": "plan-only,clone,replace",
			},
		},
	}
	return dump.Run(ctx, run, NewUpload(run, objectBackend, e.Store, e.Log), e.Store)
}

func ResolveDatabaseEngine(target model.BackupTarget, engine string, remoteSnapshotRequired bool) (model.BackupTarget, string, error) {
	target = model.NormalizeBackupTarget(target)
	engine = strings.TrimSpace(strings.ToLower(engine))
	if engine == "" {
		engine = target.Engine
	}
	if engine == "" {
		engine = model.BackupEngineLogicalPGDump
	}
	switch engine {
	case model.BackupEngineLogicalPGDump:
		if remoteSnapshotRequired || target.RemoteSnapshotRequired {
			return target, "", fmt.Errorf("remote_snapshot_required requires engine %q", model.BackupEngineLonghornSnapshot)
		}
	case model.BackupEngineLonghornSnapshot:
		if target.Type != model.BackupTargetAppDatabase && target.Type != model.BackupTargetControlPlaneDatabase {
			return target, "", fmt.Errorf("engine %q is supported only for %s targets", model.BackupEngineLonghornSnapshot, model.BackupTargetAppDatabase)
		}
		target.RemoteSnapshotRequired = true
	default:
		return target, "", fmt.Errorf("unsupported backup engine %q", engine)
	}
	target.Engine = engine
	return target, engine, nil
}
