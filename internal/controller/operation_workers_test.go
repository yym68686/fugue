package controller

import (
	"context"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/sourceimport"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"io"
	"log"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type blockingImporter struct {
	started chan struct{}
	release chan struct{}
}

func (i *blockingImporter) ImportDockerImageSource(context.Context, sourceimport.DockerImageSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	return sourceimport.GitHubSourceImportOutput{}, fmt.Errorf("unexpected docker image import")
}

func (i *blockingImporter) ImportGitHubSource(ctx context.Context, req sourceimport.GitHubSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	select {
	case <-i.started:
	default:
		close(i.started)
	}
	select {
	case <-ctx.Done():
		return sourceimport.GitHubSourceImportOutput{}, ctx.Err()
	case <-i.release:
	}
	return sourceimport.GitHubSourceImportOutput{
		ImportResult: sourceimport.GitHubImportResult{BuildStrategy: model.AppBuildStrategyDockerfile, ImageRef: "registry.push.example/fugue-apps/demo:git-abc123", DetectedPort: 8080, ExposesPublicService: true},
		Source:       model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: req.RepoURL, RepoBranch: stringsOrDefault(req.Branch, "main"), BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile"},
	}, nil
}

func (i *blockingImporter) ImportUploadedArchiveSource(context.Context, sourceimport.UploadSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	return sourceimport.GitHubSourceImportOutput{}, fmt.Errorf("unexpected upload import")
}

func (i *blockingImporter) SuggestGitHubComposeServiceEnv(context.Context, sourceimport.GitHubComposeServiceEnvRequest) (sourceimport.ComposeServiceEnvSuggestion, error) {
	return sourceimport.ComposeServiceEnvSuggestion{}, nil
}

func (i *blockingImporter) SuggestUploadedComposeServiceEnv(context.Context, sourceimport.UploadComposeServiceEnvRequest) (sourceimport.ComposeServiceEnvSuggestion, error) {
	return sourceimport.ComposeServiceEnvSuggestion{}, nil
}

type controlledImporter struct {
	mu       sync.Mutex
	started  chan string
	releases map[string]chan struct{}
}

func newControlledImporter() *controlledImporter {
	return &controlledImporter{started: make(chan string, 16), releases: map[string]chan struct{}{}}
}

func (i *controlledImporter) ImportDockerImageSource(context.Context, sourceimport.DockerImageSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	return sourceimport.GitHubSourceImportOutput{}, fmt.Errorf("unexpected docker image import")
}

func (i *controlledImporter) ImportGitHubSource(ctx context.Context, req sourceimport.GitHubSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	opID := req.JobLabels["fugue.pro/operation-id"]
	release := i.releaseChan(opID)
	select {
	case i.started <- opID:
	case <-ctx.Done():
		return sourceimport.GitHubSourceImportOutput{}, ctx.Err()
	}
	select {
	case <-ctx.Done():
		return sourceimport.GitHubSourceImportOutput{}, ctx.Err()
	case <-release:
	}
	return sourceimport.GitHubSourceImportOutput{
		ImportResult: sourceimport.GitHubImportResult{BuildStrategy: model.AppBuildStrategyDockerfile, ImageRef: "registry.push.example/fugue-apps/demo:git-abc123", DetectedPort: 8080, ExposesPublicService: true},
		Source:       model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: req.RepoURL, RepoBranch: stringsOrDefault(req.Branch, "main"), BuildStrategy: model.AppBuildStrategyDockerfile},
	}, nil
}

func (i *controlledImporter) ImportUploadedArchiveSource(context.Context, sourceimport.UploadSourceImportRequest) (sourceimport.GitHubSourceImportOutput, error) {
	return sourceimport.GitHubSourceImportOutput{}, fmt.Errorf("unexpected upload import")
}

func (i *controlledImporter) SuggestGitHubComposeServiceEnv(context.Context, sourceimport.GitHubComposeServiceEnvRequest) (sourceimport.ComposeServiceEnvSuggestion, error) {
	return sourceimport.ComposeServiceEnvSuggestion{}, nil
}

func (i *controlledImporter) SuggestUploadedComposeServiceEnv(context.Context, sourceimport.UploadComposeServiceEnvRequest) (sourceimport.ComposeServiceEnvSuggestion, error) {
	return sourceimport.ComposeServiceEnvSuggestion{}, nil
}

func (i *controlledImporter) release(opID string) {
	release := i.releaseChan(opID)
	select {
	case <-release:
	default:
		close(release)
	}
}

func (i *controlledImporter) releaseChan(opID string) chan struct{} {
	i.mu.Lock()
	defer i.mu.Unlock()
	release := i.releases[opID]
	if release == nil {
		release = make(chan struct{})
		i.releases[opID] = release
	}
	return release
}

type fakeBuilderJobClient struct {
	jobs    []kubeJobInfo
	deleted []string
}

func (f *fakeBuilderJobClient) listJobsBySelector(context.Context, string, string) ([]kubeJobInfo, error) {
	return append([]kubeJobInfo(nil), f.jobs...), nil
}

func (f *fakeBuilderJobClient) deleteJob(_ context.Context, _, name string) error {
	f.deleted = append(f.deleted, name)
	return nil
}

func TestBackgroundGitHubSyncImportDoesNotBlockForegroundOperations(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	importApp, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-import", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-import:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/import-app", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit"}, model.AppRoute{Hostname: "import.example.com", BaseDomain: "example.com", PublicURL: "https://import.example.com", ServicePort: 8080})
	mustNoErr(t, err)
	deployApp, err := stateStore.CreateApp(tenant.ID, project.ID, "demo-deploy", "", model.AppSpec{Image: "nginx:1.27", Ports: []int{80}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)
	importSpec := importApp.Spec
	importSource := *importApp.Source
	importOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: importApp.ID, DesiredSpec: &importSpec, DesiredSource: &importSource})
	mustNoErr(t, err)
	deploySpec := deployApp.Spec
	deploySpec.Image = "nginx:1.28"
	deployOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: deployApp.ID, DesiredSpec: &deploySpec})
	mustNoErr(t, err)
	importer := &blockingImporter{started: make(chan struct{}), release: make(chan struct{})}
	svc := New(stateStore, config.ControllerConfig{PollInterval: 10 * time.Millisecond, RenderDir: filepath.Join(t.TempDir(), "render")}, log.New(io.Discard, "", 0))
	svc.importer = importer
	svc.registryPushBase = "registry.push.example"
	svc.registryPullBase = "registry.push.example"
	bgDone := make(chan error, 1)
	go func() {
		bgDone <- svc.drainPendingOperationsInLane(context.Background(), operationLaneGitHubSyncImport)
	}()
	select {
	case <-importer.started:
	case <-time.After(2 * time.Second):
		t.Fatal("background import did not start")
	}
	fgDone := make(chan error, 1)
	go func() {
		fgDone <- svc.drainPendingOperationsInLane(context.Background(), operationLaneForegroundActivate)
	}()
	select {
	case err := <-fgDone:
		mustNoErr(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("foreground deploy was blocked by background import")
	}
	gotDeployOp, err := stateStore.GetOperation(deployOp.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotDeployOp.Status == model.OperationStatusCompleted, "expected deploy operation completed, got %q", gotDeployOp.Status)
	gotImportOp, err := stateStore.GetOperation(importOp.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotImportOp.Status == model.OperationStatusRunning, "expected import operation running while blocked, got %q", gotImportOp.Status)
	close(importer.release)
	select {
	case err := <-bgDone:
		mustNoErr(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("background import did not finish after release")
	}
}

func TestBackgroundGitHubSyncImportDoesNotBlockGitHubSyncDeploysForOtherApps(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	importApp, err := stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-import", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-import:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/import-app", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit"}, model.AppRoute{Hostname: "import.example.com", BaseDomain: "example.com", PublicURL: "https://import.example.com", ServicePort: 8080})
	mustNoErr(t, err)
	deployApp, err := stateStore.CreateApp(tenant.ID, project.ID, "demo-deploy", "", model.AppSpec{Image: "nginx:1.27", Ports: []int{80}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	mustNoErr(t, err)
	importSpec := importApp.Spec
	importSource := *importApp.Source
	importOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: importApp.ID, DesiredSpec: &importSpec, DesiredSource: &importSource})
	mustNoErr(t, err)
	deploySpec := deployApp.Spec
	deploySpec.Image = "nginx:1.28"
	deployOp, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: deployApp.ID, DesiredSpec: &deploySpec})
	mustNoErr(t, err)
	importer := &blockingImporter{started: make(chan struct{}), release: make(chan struct{})}
	svc := New(stateStore, config.ControllerConfig{PollInterval: 10 * time.Millisecond, RenderDir: filepath.Join(t.TempDir(), "render")}, log.New(io.Discard, "", 0))
	svc.importer = importer
	svc.registryPushBase = "registry.push.example"
	svc.registryPullBase = "registry.push.example"
	importDone := make(chan error, 1)
	go func() {
		importDone <- svc.drainPendingOperationsInLane(context.Background(), operationLaneGitHubSyncImport)
	}()
	select {
	case <-importer.started:
	case <-time.After(2 * time.Second):
		t.Fatal("background import did not start")
	}
	activateDone := make(chan error, 1)
	go func() {
		activateDone <- svc.drainPendingOperationsInLane(context.Background(), operationLaneGitHubSyncActivate)
	}()
	select {
	case err := <-activateDone:
		mustNoErr(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("github sync deploy was blocked by unrelated github sync import")
	}
	gotDeployOp, err := stateStore.GetOperation(deployOp.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotDeployOp.Status == model.OperationStatusCompleted, "expected github sync deploy operation completed, got %q", gotDeployOp.Status)
	gotImportOp, err := stateStore.GetOperation(importOp.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, gotImportOp.Status == model.OperationStatusRunning, "expected github sync import operation running while deploy completed, got %q", gotImportOp.Status)
	close(importer.release)
	select {
	case err := <-importDone:
		mustNoErr(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("background import did not finish after release")
	}
}

func TestBackgroundGitHubSyncImportWorkersProcessDifferentAppsInParallel(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	appOne := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-one", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-one:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-one", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit-one", ComposeService: "app-one"}, model.AppRoute{}))(t)
	appTwo := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-two", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-two:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-two", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit-two", ComposeService: "app-two"}, model.AppRoute{}))(t)
	specOne := appOne.Spec
	sourceOne := *appOne.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appOne.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := appTwo.Spec
	sourceTwo := *appTwo.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appTwo.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertIndependentImports(t, svc, importer, operationLaneGitHubSyncImport, opOne.ID, opTwo.ID)
}

func TestBackgroundGitHubSyncImportWorkersSerializeOperationsForSameApp(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit", ComposeService: "app"}, model.AppRoute{}))(t)
	specOne := app.Spec
	sourceOne := *app.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: app.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := app.Spec
	sourceTwo := *app.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: app.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertSerializedImports(t, svc, importer, operationLaneGitHubSyncImport, opOne.ID, opTwo.ID)
}

func TestUnboundedPendingOperationWorkersProcessDifferentAppsInParallel(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	appOne := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-one", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-one:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-one", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit-one", ComposeService: "app-one"}, model.AppRoute{}))(t)
	appTwo := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-two", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-two:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-two", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit-two", ComposeService: "app-two"}, model.AppRoute{}))(t)
	specOne := appOne.Spec
	sourceOne := *appOne.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appOne.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := appTwo.Spec
	sourceTwo := *appTwo.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appTwo.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), Config: config.ControllerConfig{PollInterval: time.Hour}, importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertIndependentImports(t, svc, importer, operationLaneGitHubSyncImport, opOne.ID, opTwo.ID)
}

func TestGitHubSyncActivateWorkersProcessDifferentAppsInParallel(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	appOne := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-one", "", model.AppSpec{Image: "registry.pull.example/fugue-apps/demo-one@sha256:1111111111111111111111111111111111111111111111111111111111111111", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-one", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, ResolvedImageRef: "registry.push.example/fugue-apps/demo-one:git-new", ComposeService: "web-one"}, model.AppRoute{}))(t)
	appTwo := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-two", "", model.AppSpec{Image: "registry.pull.example/fugue-apps/demo-two@sha256:2222222222222222222222222222222222222222222222222222222222222222", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-two", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, ResolvedImageRef: "registry.push.example/fugue-apps/demo-two:git-new", ComposeService: "web-two"}, model.AppRoute{}))(t)
	specOne := appOne.Spec
	specOne.RestartToken = "restart-one"
	sourceOne := *appOne.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appOne.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := appTwo.Spec
	specTwo.RestartToken = "restart-two"
	sourceTwo := *appTwo.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: appTwo.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	started := make(chan string, 1)
	release := make(chan struct{})
	svc := New(stateStore, config.ControllerConfig{PollInterval: time.Hour, RenderDir: filepath.Join(t.TempDir(), "render")}, log.New(io.Discard, "", 0))
	svc.registryPushBase = "registry.push.example"
	svc.registryPullBase = "registry.pull.example"
	svc.inspectManagedImage = func(ctx context.Context, imageRef string) (bool, map[string]int64, error) {
		if strings.Contains(imageRef, "demo-one") {
			select {
			case started <- imageRef:
			default:
			}
			select {
			case <-ctx.Done():
				return false, nil, ctx.Err()
			case <-release:
			}
		}
		return true, nil, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workers, stop := svc.startPendingOperationWorkers(ctx, operationLaneGitHubSyncActivate, 2)
	defer stop()
	triggerPendingOperationWorkers(workers...)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("first deploy did not start")
	}
	waitForOperationStatus(t, stateStore, opTwo.ID, model.OperationStatusCompleted)
	assertOperationStatus(t, stateStore, opOne.ID, model.OperationStatusRunning)
	close(release)
	waitForOperationStatus(t, stateStore, opOne.ID, model.OperationStatusCompleted)
	cancel()
	stop()
}

func TestUnboundedPendingOperationWorkersSerializeOperationsForSameApp(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", CommitSHA: "oldcommit", ComposeService: "app"}, model.AppRoute{}))(t)
	specOne := app.Spec
	sourceOne := *app.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: app.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := app.Spec
	sourceTwo := *app.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeBootstrap, RequestedByID: model.OperationRequestedByGitHubSyncController, AppID: app.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), Config: config.ControllerConfig{PollInterval: time.Hour}, importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertSerializedImports(t, svc, importer, operationLaneGitHubSyncImport, opOne.ID, opTwo.ID)
}

func TestForegroundImportWorkersProcessDifferentAppsInParallel(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	appOne := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-one", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-one:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-one", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", ComposeService: "app"}, model.AppRoute{}))(t)
	appTwo := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-two", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-two:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-two", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", ComposeService: "app"}, model.AppRoute{}))(t)
	specOne := appOne.Spec
	sourceOne := *appOne.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key", AppID: appOne.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := appTwo.Spec
	sourceTwo := *appTwo.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key", AppID: appTwo.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertIndependentImports(t, svc, importer, operationLaneForegroundImport, opOne.ID, opTwo.ID)
}

func TestForegroundImportWorkersSerializeOperationsForSameApp(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	app := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile", ComposeService: "app"}, model.AppRoute{}))(t)
	specOne := app.Spec
	sourceOne := *app.Source
	opOne := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key", AppID: app.ID, DesiredSpec: &specOne, DesiredSource: &sourceOne}))(t)
	specTwo := app.Spec
	sourceTwo := *app.Source
	opTwo := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key", AppID: app.ID, DesiredSpec: &specTwo, DesiredSource: &sourceTwo}))(t)
	importer := newControlledImporter()
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0), importer: importer, registryPushBase: "registry.push.example", registryPullBase: "registry.push.example", inspectManagedImage: inspectManagedImageAlwaysExists}
	assertSerializedImports(t, svc, importer, operationLaneForegroundImport, opOne.ID, opTwo.ID)
}

func TestCleanupZombieBuildJobsDeletesOrphanedActiveJobs(t *testing.T) {
	t.Parallel()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "web", "")
	runningApp := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-running", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-running:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-running", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile"}, model.AppRoute{}))(t)
	runningSpec := runningApp.Spec
	runningSource := *runningApp.Source
	runningOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, AppID: runningApp.ID, DesiredSpec: &runningSpec, DesiredSource: &runningSource, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key"}))(t)
	if _, found, err := queuetest.Claim(stateStore.OperationQueue(), operationqueue.ForegroundImport); err != nil {
		t.Fatalf("claim running import operation: %v", err)
	} else if !found {
		t.Fatal("expected running import operation to be claimed")
	}
	pendingApp := testkit.Must(stateStore.CreateImportedApp(tenant.ID, project.ID, "demo-pending", "", model.AppSpec{Image: "registry.push.example/fugue-apps/demo-pending:git-old", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo-pending", RepoBranch: "main", BuildStrategy: model.AppBuildStrategyDockerfile, DockerfilePath: "Dockerfile"}, model.AppRoute{}))(t)
	pendingSpec := pendingApp.Spec
	pendingSource := *pendingApp.Source
	pendingOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, AppID: pendingApp.ID, DesiredSpec: &pendingSpec, DesiredSource: &pendingSource, RequestedByType: model.ActorTypeAPIKey, RequestedByID: "test-key"}))(t)
	client := &fakeBuilderJobClient{jobs: []kubeJobInfo{activeBuilderJob("build-running", runningOp.ID), activeBuilderJob("build-pending", pendingOp.ID), activeBuilderJob("build-orphan", "")}}
	svc := &Service{Store: stateStore, Logger: log.New(io.Discard, "", 0)}
	mustNoErr(t, svc.cleanupZombieBuildJobsWithClient(context.Background(), client))
	sort.Strings(client.deleted)
	wantDeleted := []string{"build-orphan", "build-pending"}
	testkit.Requiref(t, fmt.Sprint(client.deleted) == fmt.Sprint(wantDeleted), "unexpected deleted jobs: got %v want %v", client.deleted, wantDeleted)
}

func activeBuilderJob(name, operationID string) kubeJobInfo {
	var job kubeJobInfo
	job.Metadata.Name = name
	job.Metadata.Labels = map[string]string{}
	if operationID != "" {
		job.Metadata.Labels["fugue.pro/operation-id"] = operationID
	}
	job.Status.Active = 1
	return job
}

func stringsOrDefault(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

// The watchdog bounds a stalled test. Worker completion and committed queue
// state establish ordering, including when a transaction is slow to commit.
func runImportWorkers(t *testing.T, svc *Service, lane operationLane) (context.Context, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- svc.drainPendingOperationsInLane(ctx, lane) }()
	}
	return ctx, done
}

func assertIndependentImports(t *testing.T, svc *Service, importer *controlledImporter, lane operationLane, first, second string) {
	t.Helper()
	ctx, done := runImportWorkers(t, svc, lane)
	pending := map[string]bool{first: true, second: true}
	for len(pending) > 0 {
		select {
		case id := <-importer.started:
			if !pending[id] {
				t.Fatalf("unexpected or duplicate start %q", id)
			}
			delete(pending, id)
		case err := <-done:
			t.Fatalf("worker exited before both imports started, missing %v, error %v", pending, err)
		case <-ctx.Done():
			t.Fatalf("imports did not overlap, missing %v", pending)
		}
	}
	for _, id := range []string{first, second} {
		assertOperationStatus(t, svc.Store, id, model.OperationStatusRunning)
	}
	importer.release(first)
	importer.release(second)
	for range 2 {
		select {
		case err := <-done:
			mustNoErr(t, err)
		case id := <-importer.started:
			t.Fatalf("import %q restarted after release", id)
		case <-ctx.Done():
			t.Fatal("parallel workers did not finish after both releases")
		}
	}
	assertOperationStatus(t, svc.Store, first, model.OperationStatusCompleted)
	assertOperationStatus(t, svc.Store, second, model.OperationStatusCompleted)
}

func assertSerializedImports(t *testing.T, svc *Service, importer *controlledImporter, lane operationLane, first, second string) {
	t.Helper()
	ctx, done := runImportWorkers(t, svc, lane)
	select {
	case id := <-importer.started:
		testkit.Equal(t, id, first)
	case <-ctx.Done():
		t.Fatal("first import did not start")
	}
	// The competing worker must inspect the queue and leave the second
	// operation pending while the first is held inside the importer.
	select {
	case err := <-done:
		mustNoErr(t, err)
	case id := <-importer.started:
		t.Fatalf("import %q overlapped the first import", id)
	case <-ctx.Done():
		t.Fatal("competing worker did not finish its claim")
	}
	assertOperationStatus(t, svc.Store, first, model.OperationStatusRunning)
	assertOperationStatus(t, svc.Store, second, model.OperationStatusPending)
	importer.release(first)
	select {
	case id := <-importer.started:
		testkit.Equal(t, id, second)
	case err := <-done:
		t.Fatalf("worker stopped before the second import, error %v", err)
	case <-ctx.Done():
		t.Fatal("second import did not start after release")
	}
	assertOperationStatus(t, svc.Store, first, model.OperationStatusCompleted)
	assertOperationStatus(t, svc.Store, second, model.OperationStatusRunning)
	importer.release(second)
	select {
	case err := <-done:
		mustNoErr(t, err)
	case id := <-importer.started:
		t.Fatalf("unexpected third start %q", id)
	case <-ctx.Done():
		t.Fatal("second import did not finish after release")
	}
	assertOperationStatus(t, svc.Store, second, model.OperationStatusCompleted)
}

func assertOperationStatus(t *testing.T, stateStore *store.Store, operationID string, want string) {
	t.Helper()
	op := testkit.Must(stateStore.GetOperation(operationID))(t)
	testkit.Requiref(t, op.Status == want, "expected operation %s status %q, got %q", operationID, want, op.Status)
}

func waitForOperationStatus(t *testing.T, stateStore *store.Store, operationID string, want string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		op := testkit.Must(stateStore.GetOperation(operationID))(t)
		if op.Status == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	assertOperationStatus(t, stateStore, operationID, want)
}
