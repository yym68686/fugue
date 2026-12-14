package controller

import (
	"context"
	"errors"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newSourceSyncFixture(t *testing.T) (*store.Store, model.App) {
	t.Helper()
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, "Source fixture")
	project := mustCreateProject(t, st, tenant.ID, "source-fixture", "")
	app := testkit.Must(st.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "source-fixture", "", model.AppSpec{Image: "registry.example.test/fixture:stable", Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/fixture", RepoBranch: "main", CommitSHA: "stable", BuildStrategy: model.AppBuildStrategyDockerfile}))(t)
	return st, app
}

func TestGitHubChecksAdvanceHealthyFactsAndRejectLateRebind(t *testing.T) {
	st, app := newSourceSyncFixture(t)
	now := time.Now().UTC()
	svc := &Service{Store: st, Logger: log.New(io.Discard, "", 0), Config: config.ControllerConfig{GitHubSyncTimeout: time.Second}, now: func() time.Time { return now }, latestGitHubCommit: func(context.Context, string, string, string) (string, string, error) { return "stable", "main", nil }}
	for i := 0; i < 2; i++ {
		mustNoErr(t, svc.syncGitHubApps(context.Background()))
		got := testkit.Must(st.GetApp(app.ID))(t)
		testkit.Require(t, !(got.Status.SourceSync == nil || !got.Status.SourceSync.LastCheckedAt.Equal(now) || !got.Status.SourceSync.LastSuccessAt.Equal(now)), "successful healthy check did not advance fact")
		now = now.Add(time.Minute)
	}
	svc.latestGitHubCommit = func(context.Context, string, string, string) (string, string, error) {
		source := *model.AppOriginSource(app)
		source.RepoBranch = "replacement"
		testkit.NoErr(t, testkit.Err(st.UpdateAppOriginSource(app.ID, source)))
		return "new-commit", "main", nil
	}
	mustNoErr(t, svc.syncGitHubApps(context.Background()))
	ops := testkit.Must(st.ListOperationsByApp(app.TenantID, true, app.ID))(t)
	testkit.Require(t, len(ops) == 0, "late source check queued a build after rebind")
	got := testkit.Must(st.GetApp(app.ID))(t)
	testkit.Require(t, !(got.Status.SourceSync != nil || model.AppOriginSource(got).RepoBranch != "replacement"), "late check changed rebound state")
}

func TestGitHubChecksContinueDuringBlockedFullReconcile(t *testing.T) {
	st, _ := newSourceSyncFixture(t)
	blocked := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/managedapps") {
			once.Do(func() { close(blocked) })
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[]}`)
	}))
	defer server.Close()
	var checks atomic.Int32
	svc := New(st, config.ControllerConfig{DatabaseURL: "postgres://127.0.0.1:1/unavailable?sslmode=disable", KubectlApply: true, PollInterval: time.Hour, FallbackPollInterval: time.Hour, ManagedAppReconcileFallbackInterval: time.Hour, GitHubSyncInterval: 20 * time.Millisecond, GitHubSyncTimeout: time.Second, RenderDir: t.TempDir()}, log.New(io.Discard, "", 0))
	svc.newKubeClient = func(namespace string) (*kubeClient, error) {
		return &kubeClient{client: server.Client(), baseURL: server.URL, namespace: namespace}, nil
	}
	svc.latestGitHubCommit = func(context.Context, string, string, string) (string, string, error) {
		checks.Add(1)
		return "stable", "main", nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.runActiveLoop(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("leader shutdown did not join blocked tasks")
		}
	}()
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("full reconcile did not block")
	}
	deadline := time.Now().Add(2 * time.Second)
	for checks.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	testkit.Require(t, checks.Load() >= 2, "full reconcile blocked source checks")
}

func TestGitHubCheckWorkerDoesNotOverlapOrRecordCancellationAsFailure(t *testing.T) {
	st, app := newSourceSyncFixture(t)
	started := make(chan struct{})
	var calls atomic.Int32
	svc := &Service{Store: st, Config: config.ControllerConfig{GitHubSyncInterval: time.Millisecond, GitHubSyncTimeout: time.Second}, Logger: log.New(io.Discard, "", 0), latestGitHubCommit: func(ctx context.Context, _, _, _ string) (string, string, error) {
		calls.Add(1)
		close(started)
		<-ctx.Done()
		return "", "", ctx.Err()
	}}
	stop := svc.startGitHubSourceSync(context.Background(), func() { t.Error("canceled pass triggered workers") })
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	time.Sleep(20 * time.Millisecond)
	stop()
	testkit.Require(t, calls.Load() == 1, "overlapping checks")
	got := testkit.Must(st.GetApp(app.ID))(t)
	testkit.Require(t, got.Status.SourceSync == nil, "leadership cancellation became a repository failure")
}

func TestCompletedDeployReadRetriesOnlyTransientErrors(t *testing.T) {
	transientCalls := 0
	_, err := retryCompletedDeployRead(context.Background(), func() ([]model.Operation, error) {
		transientCalls++
		if transientCalls == 1 {
			return nil, context.DeadlineExceeded
		}
		return nil, nil
	})
	testkit.Requiref(t, !(err != nil || transientCalls != 2), "transient calls=%d err=%v", transientCalls, err)
	terminalCalls := 0
	invalid := errors.New("invalid query")
	_, err = retryCompletedDeployRead(context.Background(), func() ([]model.Operation, error) { terminalCalls++; return nil, invalid })
	testkit.Require(t, !(!errors.Is(err, invalid) || terminalCalls != 1), "permanent failure retried or hidden")
	ctx, cancel := context.WithCancel(context.Background())
	_, err = retryCompletedDeployRead(ctx, func() ([]model.Operation, error) { cancel(); return nil, context.DeadlineExceeded })
	testkit.Require(t, err != nil, "canceled guard succeeded")
}

func TestStaleDeployGuardFindsMatchingCandidateBeyondFirstPage(t *testing.T) {
	st, app := newSourceSyncFixture(t)
	stale, err := st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	// Keep the original request as the history cursor, without leaving
	// an earlier pending operation in front of the deployments under test.
	if _, err := queuetest.FailCurrent(st, stale.ID, "historical request"); err != nil {
		t.Fatal(err)
	}
	live := app.Spec
	live.Image = "registry.example.test/fixture:live"
	matched, err := st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &live})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(storetest.Complete(st, matched.ID, "", "done")))
	current, err := st.GetApp(app.ID)
	mustNoErr(t, err)
	for i := 0; i < store.CompletedDeployCandidatePageSize+2; i++ {
		other := live
		other.Image = "registry.example.test/fixture:other"
		op := testkit.Must(st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &other}))(t)
		testkit.NoErr(t, testkit.Err(storetest.Complete(st, op.ID, "", "done")))
	}
	svc := &Service{Store: st}
	got, found, err := svc.completedDeployAfterOperationMatchingCurrentApp(context.Background(), stale, current)
	testkit.Requiref(t, !(err != nil || !found || got.ID != matched.ID), "found=%v id=%s err=%v", found, got.ID, err)
}
